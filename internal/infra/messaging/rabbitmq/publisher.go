package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	defaultExchange                         = "vms.convert"
	defaultQueue                            = "vms.convert"
	defaultPeriodRecordingDelayExchange     = "vms.jobs.delay"
	defaultPeriodRecordingDelayQueue        = "vms.scheduler.period_recording.delay"
	defaultPeriodRecordingDelayRoutingKey   = "period_recording.delay"
	defaultPeriodRecordingReleaseExchange   = "vms.jobs.release"
	defaultPeriodRecordingReleaseQueue      = "vms.scheduler.period_recording.release"
	defaultPeriodRecordingReleaseRoutingKey = "period_recording.release"
)

var defaultRoutingKeys = []string{"convert.recording", "convert.replay"}

type Config struct {
	URL            string
	ReconnectDelay time.Duration
	Observer       Observer
}

type Observer interface {
	SetConnected(connected bool)
}

type Publisher struct {
	url            string
	reconnectDelay time.Duration
	logger         *slog.Logger
	observer       Observer

	mu        sync.RWMutex
	conn      *amqp.Connection
	channel   *amqp.Channel
	lastErr   string
	publishMu sync.Mutex
}

func NewPublisher(cfg Config, logger *slog.Logger) *Publisher {
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 2 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Publisher{
		url:            cfg.URL,
		reconnectDelay: cfg.ReconnectDelay,
		logger:         logger,
		observer:       cfg.Observer,
	}
}

func (p *Publisher) Name() string {
	return "rabbitmq"
}

func (p *Publisher) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			p.disconnect()
			return nil
		}

		conn, err := amqp.Dial(p.url)
		if err != nil {
			p.setDisconnected(err)
			p.logger.Warn("rabbitmq connection failed", "err", err)
			if !waitForNextAttempt(ctx, p.reconnectDelay) {
				return nil
			}
			continue
		}

		if err := p.runConnected(ctx, conn); err != nil {
			p.logger.Warn("rabbitmq publisher cycle failed", "err", err)
			p.setDisconnected(err)
		}
		p.disconnect()

		if !waitForNextAttempt(ctx, p.reconnectDelay) {
			return nil
		}
	}
}

func (p *Publisher) Check(context.Context) error {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.conn != nil && !p.conn.IsClosed() && p.channel != nil {
		return nil
	}
	if p.lastErr == "" {
		return errors.New("not connected")
	}
	return fmt.Errorf("not connected: %s", p.lastErr)
}

func (p *Publisher) PublishConversion(ctx context.Context, candidate conversioncandidate.Candidate) error {
	body, err := encodePayload(candidate, time.Now().UTC())
	if err != nil {
		return err
	}

	routingKey, err := routingKeyFor(candidate.MediaType)
	if err != nil {
		return err
	}

	p.publishMu.Lock()
	defer p.publishMu.Unlock()

	p.mu.RLock()
	channel := p.channel
	p.mu.RUnlock()
	if channel == nil {
		return errors.New("rabbitmq channel not ready")
	}

	return channel.PublishWithContext(ctx, defaultExchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		Body:         body,
	})
}

func (p *Publisher) PublishDelayedPeriodRecording(ctx context.Context, job schedulersvc.PeriodRecordingJob) error {
	body, err := encodePeriodRecordingPayload(job, time.Now().UTC())
	if err != nil {
		return err
	}

	p.publishMu.Lock()
	defer p.publishMu.Unlock()

	p.mu.RLock()
	channel := p.channel
	p.mu.RUnlock()
	if channel == nil {
		return errors.New("rabbitmq channel not ready")
	}

	releaseAt := job.ReleaseAt.UTC()
	delay := time.Until(releaseAt)
	publishing := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		Body:         body,
	}

	if delay <= 0 {
		return channel.PublishWithContext(ctx, defaultPeriodRecordingReleaseExchange, defaultPeriodRecordingReleaseRoutingKey, false, false, publishing)
	}

	publishing.Expiration = fmt.Sprintf("%d", delay.Milliseconds())
	return channel.PublishWithContext(ctx, defaultPeriodRecordingDelayExchange, defaultPeriodRecordingDelayRoutingKey, false, false, publishing)
}

func (p *Publisher) runConnected(ctx context.Context, conn *amqp.Connection) error {
	channel, err := conn.Channel()
	if err != nil {
		return err
	}
	defer func() { _ = channel.Close() }()

	if err := setupTopology(channel); err != nil {
		return err
	}

	p.setConnected(conn, channel)
	p.logger.Info("rabbitmq publisher connected", "exchange", defaultExchange, "queue", defaultQueue)

	connCloseCh := conn.NotifyClose(make(chan *amqp.Error, 1))
	channelCloseCh := channel.NotifyClose(make(chan *amqp.Error, 1))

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
	}
}

func setupTopology(channel *amqp.Channel) error {
	if err := channel.ExchangeDeclare(defaultExchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := channel.QueueDeclare(defaultQueue, true, false, false, false, nil); err != nil {
		return err
	}
	for _, key := range defaultRoutingKeys {
		if err := channel.QueueBind(defaultQueue, key, defaultExchange, false, nil); err != nil {
			return err
		}
	}
	if err := channel.ExchangeDeclare(defaultPeriodRecordingDelayExchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if err := channel.ExchangeDeclare(defaultPeriodRecordingReleaseExchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := channel.QueueDeclare(defaultPeriodRecordingDelayQueue, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    defaultPeriodRecordingReleaseExchange,
		"x-dead-letter-routing-key": defaultPeriodRecordingReleaseRoutingKey,
	}); err != nil {
		return err
	}
	if _, err := channel.QueueDeclare(defaultPeriodRecordingReleaseQueue, true, false, false, false, nil); err != nil {
		return err
	}
	if err := channel.QueueBind(defaultPeriodRecordingDelayQueue, defaultPeriodRecordingDelayRoutingKey, defaultPeriodRecordingDelayExchange, false, nil); err != nil {
		return err
	}
	if err := channel.QueueBind(defaultPeriodRecordingReleaseQueue, defaultPeriodRecordingReleaseRoutingKey, defaultPeriodRecordingReleaseExchange, false, nil); err != nil {
		return err
	}
	return nil
}

func routingKeyFor(mediaType string) (string, error) {
	switch mediaType {
	case conversioncandidate.MediaTypeRecording:
		return "convert.recording", nil
	case conversioncandidate.MediaTypeReplay:
		return "convert.replay", nil
	default:
		return "", fmt.Errorf("invalid media type: %q", mediaType)
	}
}

func (p *Publisher) setConnected(conn *amqp.Connection, channel *amqp.Channel) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.conn = conn
	p.channel = channel
	p.lastErr = ""
	if p.observer != nil {
		p.observer.SetConnected(true)
	}
}

func (p *Publisher) setDisconnected(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.conn = nil
	p.channel = nil
	if err != nil {
		p.lastErr = err.Error()
		if p.observer != nil {
			p.observer.SetConnected(false)
		}
		return
	}
	p.lastErr = "disconnected"
	if p.observer != nil {
		p.observer.SetConnected(false)
	}
}

func (p *Publisher) disconnect() {
	p.mu.Lock()
	conn := p.conn
	channel := p.channel
	p.conn = nil
	p.channel = nil
	p.mu.Unlock()

	if channel != nil {
		_ = channel.Close()
	}
	if conn != nil && !conn.IsClosed() {
		_ = conn.Close()
	}
}

func waitForNextAttempt(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

var _ schedulersvc.Publisher = (*Publisher)(nil)
