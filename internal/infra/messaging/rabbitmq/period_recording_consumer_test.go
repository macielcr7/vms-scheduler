package rabbitmq

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type periodAckSpy struct {
	acks, nacks int
	requeue     bool
}

type blockingAck struct{ transport *boundedConn }

func (a blockingAck) Ack(_ uint64, _ bool) error {
	_, err := a.transport.Write([]byte("ack"))
	return err
}
func (blockingAck) Nack(uint64, bool, bool) error { return errors.New("unexpected nack") }
func (blockingAck) Reject(uint64, bool) error     { return errors.New("unexpected reject") }

func TestDeliveryDeadlineInterruptsBlockedAcknowledgement(t *testing.T) {
	client, broker := net.Pipe()
	defer broker.Close()
	transport := &boundedConn{Conn: client, writeTimeout: time.Second}
	defer transport.close()
	consumer := testConsumer(Config{DeliveryTimeout: 30 * time.Millisecond, WriteTimeout: time.Second}, &periodRunnerSpy{})
	delivery := testDelivery(&periodAckSpy{})
	delivery.Acknowledger = blockingAck{transport}
	start := time.Now()
	err := consumer.handleBoundedDelivery(context.Background(), delivery, transport.close)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("blocked acknowledgement exceeded delivery deadline")
	}
}

func TestCanceledDeliveryIsNotAdmitted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ack := &periodAckSpy{}
	runner := &periodRunnerSpy{}
	err := testConsumer(Config{}, runner).handleDelivery(ctx, testDelivery(ack))
	if !errors.Is(err, context.Canceled) || len(runner.ids) != 0 || ack.acks != 0 {
		t.Fatalf("err=%v ids=%v ack=%+v", err, runner.ids, ack)
	}
}

func (a *periodAckSpy) Ack(_ uint64, _ bool) error { a.acks++; return nil }
func (a *periodAckSpy) Nack(_ uint64, _ bool, requeue bool) error {
	a.nacks++
	a.requeue = requeue
	return nil
}
func (a *periodAckSpy) Reject(_ uint64, _ bool) error { return nil }

type periodRunnerSpy struct {
	ids   []uint64
	err   error
	block bool
}

func (r *periodRunnerSpy) ExecuteByID(ctx context.Context, id uint64) error {
	r.ids = append(r.ids, id)
	if r.block {
		<-ctx.Done()
		return ctx.Err()
	}
	return r.err
}

func testConsumer(cfg Config, runner *periodRunnerSpy) *PeriodRecordingConsumer {
	return NewPeriodRecordingConsumer(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), runner)
}
func testDelivery(ack *periodAckSpy) amqp.Delivery {
	return amqp.Delivery{Acknowledger: ack, DeliveryTag: 1, Body: []byte(`{"period_recording_id":42,"release_at":"2026-03-20T12:00:00Z"}`)}
}

func TestPeriodDeliveryTargetsPayloadIDAndDefersFailuresToDatabase(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "accepted", true: "retry"}[fail], func(t *testing.T) {
			ack := &periodAckSpy{}
			runner := &periodRunnerSpy{}
			if fail {
				runner.err = errors.New("database unavailable")
			}
			consumer := testConsumer(Config{RetryDelay: time.Millisecond, MaxDeliveryAttempts: 3}, runner)
			started := time.Now()
			if err := consumer.handleDelivery(context.Background(), testDelivery(ack)); err != nil {
				t.Fatal(err)
			}
			wantAttempts := 1
			if fail {
				wantAttempts = 3
			}
			if len(runner.ids) != wantAttempts {
				t.Fatalf("ids=%v", runner.ids)
			}
			for _, id := range runner.ids {
				if id != 42 {
					t.Fatalf("ids=%v", runner.ids)
				}
			}
			if fail && time.Since(started) < 2*time.Millisecond {
				t.Fatal("retries had no backoff")
			}
			if ack.acks != 1 || ack.nacks != 0 {
				t.Fatalf("ack=%+v", ack)
			}
		})
	}
}

func TestDeliveryDeadlineDefersToRecoveryAndShutdownLeavesMessageUnacked(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(map[bool]string{false: "deadline", true: "shutdown"}[shutdown], func(t *testing.T) {
			ack := &periodAckSpy{}
			runner := &periodRunnerSpy{block: true}
			consumer := testConsumer(Config{DeliveryTimeout: 25 * time.Millisecond}, runner)
			ctx := context.Background()
			if shutdown {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				timer := time.AfterFunc(10*time.Millisecond, cancel)
				defer timer.Stop()
			}
			start := time.Now()
			err := consumer.handleDelivery(ctx, testDelivery(ack))
			if time.Since(start) > time.Second {
				t.Fatal("delivery did not respect its deadline")
			}
			if shutdown {
				if !errors.Is(err, context.Canceled) || ack.acks != 0 || ack.nacks != 0 {
					t.Fatalf("err=%v ack=%+v", err, ack)
				}
			} else if err != nil || ack.acks != 1 || ack.nacks != 0 {
				t.Fatalf("err=%v ack=%+v", err, ack)
			}
		})
	}
}
