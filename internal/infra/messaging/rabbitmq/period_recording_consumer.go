package rabbitmq

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	amqp "github.com/rabbitmq/amqp091-go"
)

type periodRecordingRunner interface {
	ExecuteByID(ctx context.Context, periodRecordingID uint64) error
}

type PeriodRecordingConsumer struct {
	cfg      Config
	logger   *slog.Logger
	runner   periodRecordingRunner
	prefetch int
}

func NewPeriodRecordingConsumer(cfg Config, logger *slog.Logger, runner periodRecordingRunner) *PeriodRecordingConsumer {
	cfg = cfg.withDefaults()
	if logger == nil {
		logger = slog.Default()
	}
	return &PeriodRecordingConsumer{
		cfg: cfg, logger: logger, runner: runner, prefetch: 1,
	}
}

func (c *PeriodRecordingConsumer) Name() string {
	return "rabbitmq-period-recording-consumer"
}

func (c *PeriodRecordingConsumer) Run(ctx context.Context) error {
	if c.runner == nil {
		return nil
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		conn, transport, err := dial(ctx, c.cfg)
		if err != nil {
			c.logger.Warn("period recording consumer connection failed", "err", err)
			if !waitForNextAttempt(ctx, c.cfg.ReconnectDelay) {
				return nil
			}
			continue
		}

		err = c.runConnected(ctx, conn, transport)
		transport.close()
		if err != nil && ctx.Err() == nil {
			c.logger.Warn("period recording consumer cycle failed", "err", err)
		}
		if !waitForNextAttempt(ctx, c.cfg.ReconnectDelay) {
			return nil
		}
	}
}

func (c *PeriodRecordingConsumer) runConnected(ctx context.Context, conn *amqp.Connection, transport *boundedConn) error {
	stop := context.AfterFunc(ctx, transport.close)
	defer stop()
	setupCtx, cancel := context.WithTimeout(ctx, c.cfg.DialTimeout)
	stopSetup := context.AfterFunc(setupCtx, transport.close)
	channel, err := conn.Channel()
	if err == nil {
		err = setupPeriodRecordingTopology(channel)
	}
	if err == nil {
		err = channel.Qos(c.prefetch, 0, false)
	}
	var deliveries <-chan amqp.Delivery
	if err == nil {
		deliveries, err = channel.Consume(defaultPeriodRecordingReleaseQueue, "", false, false, false, false, nil)
	}
	if !stopSetup() || setupCtx.Err() != nil {
		transport.close()
		if setupCtx.Err() != nil {
			err = setupCtx.Err()
		}
	}
	cancel()
	if err != nil {
		return err
	}

	connCloseCh := conn.NotifyClose(make(chan *amqp.Error, 1))
	channelCloseCh := channel.NotifyClose(make(chan *amqp.Error, 1))

	for {
		select {
		case <-ctx.Done():
			return nil
		case amqpErr := <-connCloseCh:
			if amqpErr == nil {
				return errors.New("connection closed")
			}
			return amqpErr
		case amqpErr := <-channelCloseCh:
			if amqpErr == nil {
				return errors.New("channel closed")
			}
			return amqpErr
		case delivery, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			if err := c.handleBoundedDelivery(ctx, delivery, transport.close); err != nil {
				return err
			}
		}
	}
}

func (c *PeriodRecordingConsumer) handleBoundedDelivery(ctx context.Context, delivery amqp.Delivery, abort func()) error {
	deliveryCtx, cancel := context.WithTimeout(ctx, c.cfg.DeliveryTimeout)
	// The deadline includes the ACK write: closing the transport interrupts an
	// acknowledgement blocked by a broker that stopped reading.
	stop := context.AfterFunc(deliveryCtx, abort)
	err := c.handleDelivery(deliveryCtx, delivery)
	if !stop() || deliveryCtx.Err() != nil {
		abort()
		if deliveryCtx.Err() != nil {
			err = deliveryCtx.Err()
		}
	}
	cancel()
	return err
}

func (c *PeriodRecordingConsumer) handleDelivery(ctx context.Context, delivery amqp.Delivery) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	payload, err := decodePeriodRecordingPayload(delivery.Body)
	if err != nil {
		c.logger.Warn("period recording payload invalid", "err", err)
		return delivery.Ack(false)
	}

	cfg := c.cfg.withDefaults()
	// Reserve part of the delivery budget for the final ACK. If work times
	// out first, recovery is already durable and may proceed independently.
	reserve := cfg.WriteTimeout
	if reserve > cfg.DeliveryTimeout/2 {
		reserve = cfg.DeliveryTimeout / 2
	}
	runCtx, cancel := context.WithTimeout(ctx, cfg.DeliveryTimeout-reserve)
	defer cancel()
	if correlationID := strings.TrimSpace(payload.CorrelationID); correlationID != "" {
		runCtx = appshared.WithCorrelationID(runCtx, correlationID)
	}

	_, err = time.Parse(time.RFC3339, payload.ReleaseAt)
	if err != nil {
		c.logger.Warn("period recording release_at invalid", "err", err, "period_recording_id", payload.PeriodRecordingID)
		return delivery.Ack(false)
	}

	for attempt := 1; attempt <= cfg.MaxDeliveryAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if runCtx.Err() != nil {
			break
		}
		err := c.runner.ExecuteByID(runCtx, payload.PeriodRecordingID)
		if ctx.Err() != nil {
			return ctx.Err()
		} // Leave unacked on shutdown.
		if err == nil {
			return delivery.Ack(false)
		}
		c.logger.Warn("period recording processing failed", "err", err, "period_recording_id", payload.PeriodRecordingID, "attempt", attempt)
		if attempt == cfg.MaxDeliveryAttempts || runCtx.Err() != nil {
			break
		}
		delay := cfg.RetryDelay
		if delay > 30*time.Second {
			delay = 30 * time.Second
		}
		for n := 1; n < attempt && delay < 30*time.Second; n++ {
			delay *= 2
			if delay > 30*time.Second {
				delay = 30 * time.Second
			}
		}
		if !waitForNextAttempt(runCtx, delay) {
			break
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// The row was durable before publication, and the scanner includes pending,
	// scheduled and expired processing claims. It recovers this ID without an
	// endless hot redelivery loop, even when the database is unavailable now.
	c.logger.Warn("period recording deferred to database recovery", "period_recording_id", payload.PeriodRecordingID)
	return delivery.Ack(false)
}
