package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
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

// Config bounds the transport, confirmation, and delivery work.
type Config struct {
	URL                 string
	ReconnectDelay      time.Duration
	DialTimeout         time.Duration
	WriteTimeout        time.Duration
	PublishTimeout      time.Duration
	Heartbeat           time.Duration
	DeliveryTimeout     time.Duration
	RetryDelay          time.Duration
	MaxDeliveryAttempts int
	Observer            Observer
}

func (cfg Config) withDefaults() Config {
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 2 * time.Second
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 5 * time.Second
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = 5 * time.Second
	}
	if cfg.Heartbeat < time.Second {
		cfg.Heartbeat = 10 * time.Second
	}
	// AMQP heartbeats are measured in whole seconds. Keep idle failure
	// detection bounded even when a larger value is configured.
	if cfg.Heartbeat > time.Minute {
		cfg.Heartbeat = time.Minute
	}
	cfg.Heartbeat = cfg.Heartbeat.Truncate(time.Second)
	if cfg.DeliveryTimeout <= 0 {
		cfg.DeliveryTimeout = 30 * time.Second
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = time.Second
	}
	if cfg.MaxDeliveryAttempts <= 0 {
		cfg.MaxDeliveryAttempts = 3
	}
	if cfg.MaxDeliveryAttempts > 10 {
		cfg.MaxDeliveryAttempts = 10
	}
	return cfg
}

type Observer interface{ SetConnected(connected bool) }

type publishChannel interface {
	Publish(exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
	GetNextPublishSeqNo() uint64
}

type publisherSession struct {
	channel        publishChannel
	returns        <-chan amqp.Return
	confirms       <-chan amqp.Confirmation
	closeTransport func()
	done           chan struct{}
	closeOnce      sync.Once
}

func (s *publisherSession) close() {
	s.closeOnce.Do(func() {
		close(s.done)
		s.closeTransport()
	})
}

// Each family uses its own connection. Four callers may be admitted, while at
// most one publication awaits confirmation on that family's channel.
type publisherLane struct {
	name    string
	gate    chan struct{}
	serial  chan struct{}
	setup   func(*amqp.Channel) error
	session *publisherSession // protected by Publisher.mu
	lastErr string
}

type Publisher struct {
	cfg        Config
	logger     *slog.Logger
	observer   Observer
	mu         sync.RWMutex
	observerMu sync.Mutex
	conversion publisherLane
	release    publisherLane
}

func NewPublisher(cfg Config, logger *slog.Logger) *Publisher {
	cfg = cfg.withDefaults()
	if logger == nil {
		logger = slog.Default()
	}
	return &Publisher{
		cfg: cfg, logger: logger, observer: cfg.Observer,
		conversion: publisherLane{name: "conversion", gate: make(chan struct{}, 4), serial: make(chan struct{}, 1), setup: setupConversionTopology},
		release:    publisherLane{name: "period-recording", gate: make(chan struct{}, 4), serial: make(chan struct{}, 1), setup: setupPeriodRecordingTopology},
	}
}

func (p *Publisher) Name() string { return "rabbitmq" }

func (p *Publisher) Run(ctx context.Context) error {
	var workers sync.WaitGroup
	for _, lane := range []*publisherLane{&p.conversion, &p.release} {
		workers.Add(1)
		go func(lane *publisherLane) { defer workers.Done(); p.runLane(ctx, lane) }(lane)
	}
	workers.Wait()
	return nil
}

func (p *Publisher) runLane(ctx context.Context, lane *publisherLane) {
	for ctx.Err() == nil {
		conn, transport, err := dial(ctx, p.cfg)
		if err == nil {
			err = p.runConnected(ctx, lane, conn, transport)
			transport.close()
		}
		p.setDisconnected(lane, nil, err)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			p.logger.Warn("rabbitmq publisher cycle failed", "family", lane.name, "err", err)
		}
		if !waitForNextAttempt(ctx, p.cfg.ReconnectDelay) {
			return
		}
	}
}

func (p *Publisher) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, lane := range []*publisherLane{&p.conversion, &p.release} {
		if lane.session == nil {
			if lane.lastErr == "" {
				return fmt.Errorf("%s: not connected", lane.name)
			}
			return fmt.Errorf("%s: not connected: %s", lane.name, lane.lastErr)
		}
	}
	return nil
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
	return p.publish(ctx, &p.conversion, defaultExchange, routingKey, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, Timestamp: time.Now().UTC(), Body: body,
	})
}

func (p *Publisher) PublishDelayedPeriodRecording(ctx context.Context, job schedulersvc.PeriodRecordingJob) error {
	body, err := encodePeriodRecordingPayload(job, time.Now().UTC())
	if err != nil {
		return err
	}
	publishing := amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Timestamp: time.Now().UTC(), Body: body}
	delay := time.Until(job.ReleaseAt.UTC())
	if delay <= 0 {
		return p.publish(ctx, &p.release, defaultPeriodRecordingReleaseExchange, defaultPeriodRecordingReleaseRoutingKey, publishing)
	}
	// Avoid rounding a positive sub-millisecond delay to an immediate expiration.
	millis := (delay + time.Millisecond - 1) / time.Millisecond
	publishing.Expiration = fmt.Sprintf("%d", millis)
	return p.publish(ctx, &p.release, defaultPeriodRecordingDelayExchange, defaultPeriodRecordingDelayRoutingKey, publishing)
}

func (p *Publisher) publish(ctx context.Context, lane *publisherLane, exchange, key string, msg amqp.Publishing) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Bound admitted callers; each waits at most its context/publish timeout.
	select {
	case lane.gate <- struct{}{}:
		defer func() { <-lane.gate }()
	default:
		return errors.New("rabbitmq publisher busy")
	}
	pubCtx, cancel := context.WithTimeout(ctx, p.cfg.PublishTimeout)
	defer cancel()
	select {
	case lane.serial <- struct{}{}:
		defer func() { <-lane.serial }()
	case <-pubCtx.Done():
		return pubCtx.Err()
	}
	if err := pubCtx.Err(); err != nil {
		return err
	}
	p.mu.RLock()
	session := lane.session
	p.mu.RUnlock()
	if session == nil {
		return errors.New("rabbitmq channel not ready")
	}

	// Publish ignores contexts in amqp091-go v1.10. Closing this lane's
	// underlying socket interrupts blocked writes and makes an uncertain
	// channel impossible to reuse. The callback creates no waiting goroutine.
	stop := context.AfterFunc(pubCtx, func() { p.setDisconnected(lane, session, pubCtx.Err()) })
	defer stop()
	msg.MessageId = uuid.NewString()
	seq := session.channel.GetNextPublishSeqNo()
	if err := pubCtx.Err(); err != nil {
		p.setDisconnected(lane, session, err)
		return err
	}
	select {
	case <-session.done:
		return errors.New("rabbitmq connection closed before publish")
	default:
	}
	if err := session.channel.Publish(exchange, key, true, false, msg); err != nil {
		p.setDisconnected(lane, session, err)
		if pubCtx.Err() != nil {
			return pubCtx.Err()
		}
		return fmt.Errorf("rabbitmq publish: %w", err)
	}

	var returned *amqp.Return
	for {
		select {
		case ret, ok := <-session.returns:
			if !ok {
				p.setDisconnected(lane, session, errors.New("return channel closed"))
				return errors.New("rabbitmq return channel closed")
			}
			if ret.MessageId != msg.MessageId || returned != nil {
				p.setDisconnected(lane, session, errors.New("unexpected returned message"))
				return errors.New("rabbitmq unexpected returned message")
			}
			returned = &ret
		case confirmation, ok := <-session.confirms:
			if !ok || confirmation.DeliveryTag != seq {
				p.setDisconnected(lane, session, errors.New("unexpected publisher confirmation"))
				return errors.New("rabbitmq unexpected publisher confirmation")
			}
			// In v1.10 the reader dispatches basic.return synchronously before
			// basic.ack; select can choose the ack first if both are buffered.
			select {
			case ret, ok := <-session.returns:
				if !ok || ret.MessageId != msg.MessageId || returned != nil {
					p.setDisconnected(lane, session, errors.New("unexpected returned message"))
					return errors.New("rabbitmq unexpected returned message")
				}
				returned = &ret
			default:
			}
			if !stop() || pubCtx.Err() != nil {
				p.setDisconnected(lane, session, pubCtx.Err())
				return pubCtx.Err()
			}
			if returned != nil {
				return fmt.Errorf("rabbitmq unroutable message: %d %s", returned.ReplyCode, returned.ReplyText)
			}
			if !confirmation.Ack {
				return errors.New("rabbitmq publish negatively acknowledged")
			}
			return nil
		case <-session.done:
			if pubCtx.Err() != nil {
				return pubCtx.Err()
			}
			return errors.New("rabbitmq connection closed during publish")
		case <-pubCtx.Done():
			p.setDisconnected(lane, session, pubCtx.Err())
			return pubCtx.Err()
		}
	}
}

func (p *Publisher) runConnected(ctx context.Context, lane *publisherLane, conn *amqp.Connection, transport *boundedConn) error {
	// Channel opening and topology declarations are RPCs, so the setup deadline
	// must close the socket even when the peer keeps sending heartbeats.
	setupCtx, cancel := context.WithTimeout(ctx, p.cfg.DialTimeout)
	stop := context.AfterFunc(setupCtx, transport.close)
	channel, err := conn.Channel()
	if err == nil {
		err = lane.setup(channel)
	}
	if err == nil {
		err = channel.Confirm(false)
	}
	if !stop() || setupCtx.Err() != nil {
		transport.close()
		if setupCtx.Err() != nil {
			err = setupCtx.Err()
		}
	}
	cancel()
	if err != nil {
		return err
	}

	session := &publisherSession{
		channel:        channel,
		returns:        channel.NotifyReturn(make(chan amqp.Return, 1)),
		confirms:       channel.NotifyPublish(make(chan amqp.Confirmation, 1)),
		closeTransport: transport.close,
		done:           make(chan struct{}),
	}
	connClose := conn.NotifyClose(make(chan *amqp.Error, 1))
	channelClose := channel.NotifyClose(make(chan *amqp.Error, 1))
	p.setConnected(lane, session)
	defer p.setDisconnected(lane, session, nil)
	p.logger.Info("rabbitmq publisher connected", "family", lane.name)
	select {
	case <-ctx.Done():
		return nil
	case <-session.done:
		return errors.New("publisher session closed")
	case amqpErr := <-connClose:
		if amqpErr == nil {
			return errors.New("connection closed")
		}
		return amqpErr
	case amqpErr := <-channelClose:
		if amqpErr == nil {
			return errors.New("channel closed")
		}
		return amqpErr
	}
}

func (p *Publisher) setConnected(lane *publisherLane, session *publisherSession) {
	p.mu.Lock()
	lane.session, lane.lastErr = session, ""
	p.mu.Unlock()
	p.updateObserver()
}

func (p *Publisher) setDisconnected(lane *publisherLane, expected *publisherSession, err error) {
	p.mu.Lock()
	if expected != nil && lane.session != expected {
		p.mu.Unlock()
		expected.close()
		return
	}
	session := lane.session
	lane.session = nil
	if err != nil {
		lane.lastErr = err.Error()
	} else {
		lane.lastErr = "disconnected"
	}
	p.mu.Unlock()
	if session != nil {
		session.close()
	}
	p.updateObserver()
}

func (p *Publisher) updateObserver() {
	if p.observer == nil {
		return
	}
	// Serialize metric updates, but never call an observer while holding the
	// state lock used by readiness and transport cancellation.
	p.observerMu.Lock()
	defer p.observerMu.Unlock()
	p.mu.RLock()
	connected := p.conversion.session != nil && p.release.session != nil
	p.mu.RUnlock()
	p.observer.SetConnected(connected)
}

func setupConversionTopology(channel *amqp.Channel) error {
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
	return nil
}

func setupPeriodRecordingTopology(channel *amqp.Channel) error {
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
