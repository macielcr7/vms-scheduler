package rabbitmq

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	amqp "github.com/rabbitmq/amqp091-go"
)

type periodRecordingRunner interface {
	Execute(ctx context.Context, now time.Time) error
}

type PeriodRecordingConsumer struct {
	url            string
	reconnectDelay time.Duration
	logger         *slog.Logger
	runner         periodRecordingRunner
	prefetch       int
}

func NewPeriodRecordingConsumer(cfg Config, logger *slog.Logger, runner periodRecordingRunner) *PeriodRecordingConsumer {
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 2 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &PeriodRecordingConsumer{
		url:            cfg.URL,
		reconnectDelay: cfg.ReconnectDelay,
		logger:         logger,
		runner:         runner,
		prefetch:       1,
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

		conn, err := amqp.Dial(c.url)
		if err != nil {
			c.logger.Warn("period recording consumer connection failed", "err", err)
			if !waitForNextAttempt(ctx, c.reconnectDelay) {
				return nil
			}
			continue
		}

		err = c.runConnected(ctx, conn)
		_ = conn.Close()
		if err != nil && ctx.Err() == nil {
			c.logger.Warn("period recording consumer cycle failed", "err", err)
		}
		if !waitForNextAttempt(ctx, c.reconnectDelay) {
			return nil
		}
	}
}

func (c *PeriodRecordingConsumer) runConnected(ctx context.Context, conn *amqp.Connection) error {
	channel, err := conn.Channel()
	if err != nil {
		return err
	}
	defer func() { _ = channel.Close() }()

	if err := setupTopology(channel); err != nil {
		return err
	}
	if err := channel.Qos(c.prefetch, 0, false); err != nil {
		return err
	}

	deliveries, err := channel.Consume(defaultPeriodRecordingReleaseQueue, "", false, false, false, false, nil)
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
			if err := c.handleDelivery(ctx, delivery); err != nil {
				return err
			}
		}
	}
}

func (c *PeriodRecordingConsumer) handleDelivery(ctx context.Context, delivery amqp.Delivery) error {
	payload, err := decodePeriodRecordingPayload(delivery.Body)
	if err != nil {
		c.logger.Warn("period recording payload invalid", "err", err)
		return delivery.Ack(false)
	}

	runCtx := ctx
	if correlationID := strings.TrimSpace(payload.CorrelationID); correlationID != "" {
		runCtx = appshared.WithCorrelationID(runCtx, correlationID)
	}

	releaseAt, err := time.Parse(time.RFC3339, payload.ReleaseAt)
	if err != nil {
		c.logger.Warn("period recording release_at invalid", "err", err, "period_recording_id", payload.PeriodRecordingID)
		return delivery.Ack(false)
	}

	if err := c.runner.Execute(runCtx, releaseAt.UTC()); err != nil {
		c.logger.Warn("period recording processing failed", "err", err, "period_recording_id", payload.PeriodRecordingID)
		if shouldRequeuePeriodRecording(err) {
			return delivery.Nack(false, true)
		}
		return delivery.Ack(false)
	}

	return delivery.Ack(false)
}

func shouldRequeuePeriodRecording(err error) bool {
	return errors.Is(err, repositorycommon.ErrUnavailable)
}
