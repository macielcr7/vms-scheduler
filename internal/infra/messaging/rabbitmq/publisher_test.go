package rabbitmq

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type fakeObserver struct {
	mu        sync.Mutex
	connected []bool
}

func (f *fakeObserver) SetConnected(connected bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connected = append(f.connected, connected)
}

type blockingObserver struct {
	started chan struct{}
	unblock chan struct{}
}

func (o *blockingObserver) SetConnected(bool) { close(o.started); <-o.unblock }

func TestReadinessDoesNotWaitForObserver(t *testing.T) {
	observer := &blockingObserver{started: make(chan struct{}), unblock: make(chan struct{})}
	p := NewPublisher(Config{Observer: observer}, nil)
	done := make(chan struct{})
	go func() { p.setConnected(&p.conversion, testSession(nil, nil, nil, func() {})); close(done) }()
	<-observer.started
	checked := make(chan error, 1)
	go func() { checked <- p.Check(context.Background()) }()
	select {
	case err := <-checked:
		if err == nil {
			t.Fatal("release lane should be unavailable")
		}
	case <-time.After(time.Second):
		t.Error("readiness blocked behind observer")
	}
	close(observer.unblock)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("observer did not unblock")
	}
}

type fakePublishChannel struct {
	publish func(string, string, bool, bool, amqp.Publishing) error
	seq     uint64
	onSeq   func()
}

func (f *fakePublishChannel) Publish(exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	return f.publish(exchange, key, mandatory, immediate, msg)
}
func (f *fakePublishChannel) GetNextPublishSeqNo() uint64 {
	if f.onSeq != nil {
		f.onSeq()
	}
	return f.seq
}

func testPublisher() *Publisher {
	return NewPublisher(Config{PublishTimeout: 80 * time.Millisecond}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func testSession(channel publishChannel, returns chan amqp.Return, confirms chan amqp.Confirmation, closeTransport func()) *publisherSession {
	return &publisherSession{channel: channel, returns: returns, confirms: confirms, closeTransport: closeTransport, done: make(chan struct{})}
}

func TestPublisherReadinessRequiresBothIndependentLanes(t *testing.T) {
	observer := &fakeObserver{}
	p := NewPublisher(Config{Observer: observer}, nil)
	a := testSession(nil, nil, nil, func() {})
	b := testSession(nil, nil, nil, func() {})
	p.setConnected(&p.conversion, a)
	if p.Check(context.Background()) == nil {
		t.Fatal("only one lane is ready")
	}
	p.setConnected(&p.release, b)
	if err := p.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	p.setDisconnected(&p.conversion, a, errors.New("disconnected"))
	if p.Check(context.Background()) == nil {
		t.Fatal("failed lane must make publisher not ready")
	}
	if len(observer.connected) != 3 || observer.connected[0] || !observer.connected[1] || observer.connected[2] {
		t.Fatalf("observer events=%v", observer.connected)
	}
}

func TestMandatoryReturnAndConfirmationAreCorrelated(t *testing.T) {
	for _, tc := range []struct {
		name          string
		returned, ack bool
		want          string
	}{
		{"routed", false, true, ""}, {"unroutable", true, true, "unroutable"}, {"nack", false, false, "negatively acknowledged"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPublisher()
			returns := make(chan amqp.Return, 1)
			confirms := make(chan amqp.Confirmation, 1)
			ch := &fakePublishChannel{seq: 7}
			ch.publish = func(exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
				if exchange != "exchange" || key != "key" || !mandatory || immediate || msg.MessageId == "" {
					t.Fatalf("unexpected publish: %q %q mandatory=%v immediate=%v msg=%+v", exchange, key, mandatory, immediate, msg)
				}
				// Both events are ready before select, exercising its arbitrary order.
				if tc.returned {
					returns <- amqp.Return{MessageId: msg.MessageId, ReplyCode: 312, ReplyText: "NO_ROUTE"}
				}
				confirms <- amqp.Confirmation{DeliveryTag: 7, Ack: tc.ack}
				return nil
			}
			session := testSession(ch, returns, confirms, func() {})
			p.setConnected(&p.conversion, session)
			err := p.publish(context.Background(), &p.conversion, "exchange", "key", amqp.Publishing{})
			if tc.want == "" && err != nil {
				t.Fatal(err)
			}
			if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("err=%v want %q", err, tc.want)
			}
			if p.conversion.session != session {
				t.Fatal("definite result should retain the channel")
			}
		})
	}
}

func TestUncertainPublishClosesOnlyItsOwnConnection(t *testing.T) {
	p := testPublisher()
	client, broker := net.Pipe() // The broker never reads.
	defer broker.Close()
	transport := &boundedConn{Conn: client, writeTimeout: time.Second}
	writing := make(chan struct{})
	blocked := &fakePublishChannel{seq: 1, publish: func(_ string, _ string, _, _ bool, _ amqp.Publishing) error {
		close(writing)
		_, err := transport.Write([]byte("publish"))
		return err
	}}
	conversion := testSession(blocked, make(chan amqp.Return, 1), make(chan amqp.Confirmation, 1), transport.close)
	releaseConfirm := make(chan amqp.Confirmation, 1)
	release := testSession(&fakePublishChannel{seq: 1, publish: func(_ string, _ string, _, _ bool, _ amqp.Publishing) error {
		releaseConfirm <- amqp.Confirmation{DeliveryTag: 1, Ack: true}
		return nil
	}}, make(chan amqp.Return, 1), releaseConfirm, func() {})
	p.setConnected(&p.conversion, conversion)
	p.setConnected(&p.release, release)
	done := make(chan error, 1)
	go func() { done <- p.publish(context.Background(), &p.conversion, "x", "y", amqp.Publishing{}) }()
	<-writing
	if err := p.publish(context.Background(), &p.release, "x", "y", amqp.Publishing{}); err != nil {
		t.Fatalf("other family blocked: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := p.publish(waitCtx, &p.conversion, "x", "y", amqp.Publishing{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting error=%v", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("blocked publish err=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked publish did not stop")
	}
	if p.Check(context.Background()) == nil {
		t.Fatal("uncertain connection remained ready")
	}
	if p.release.session != release {
		t.Fatal("release connection was disconnected")
	}
	if err := p.publish(context.Background(), &p.release, "x", "y", amqp.Publishing{}); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentPublishersAreBoundedAndWaitForTheirTurn(t *testing.T) {
	p := NewPublisher(Config{PublishTimeout: time.Second}, nil)
	confirms := make(chan amqp.Confirmation, 1)
	started, resume := make(chan struct{}), make(chan struct{})
	ch := &fakePublishChannel{seq: 1}
	ch.publish = func(_ string, _ string, _, _ bool, _ amqp.Publishing) error {
		seq := ch.seq
		ch.seq++
		if seq == 1 {
			close(started)
			<-resume
		}
		confirms <- amqp.Confirmation{DeliveryTag: seq, Ack: true}
		return nil
	}
	session := testSession(ch, make(chan amqp.Return, 1), confirms, func() {})
	p.setConnected(&p.conversion, session)
	results := make(chan error, 4)
	go func() { results <- p.publish(context.Background(), &p.conversion, "x", "y", amqp.Publishing{}) }()
	<-started
	waitCtx, cancelWait := context.WithCancel(context.Background())
	defer cancelWait()
	go func() { results <- p.publish(waitCtx, &p.conversion, "x", "y", amqp.Publishing{}) }()
	for i := 0; i < 2; i++ {
		go func() { results <- p.publish(context.Background(), &p.conversion, "x", "y", amqp.Publishing{}) }()
	}
	deadline := time.Now().Add(time.Second)
	for len(p.conversion.gate) != 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(p.conversion.gate) != 4 {
		close(resume)
		t.Fatal("callers were not admitted")
	}
	if err := p.publish(context.Background(), &p.conversion, "x", "y", amqp.Publishing{}); err == nil || !strings.Contains(err.Error(), "busy") {
		close(resume)
		t.Fatalf("fifth call error=%v", err)
	}
	cancelWait()
	if err := <-results; !errors.Is(err, context.Canceled) {
		close(resume)
		t.Fatalf("canceled waiter error=%v", err)
	}
	close(resume)
	for i := 0; i < 3; i++ {
		if err := <-results; err != nil {
			t.Fatalf("admitted publish failed: %v", err)
		}
	}
}

func TestConfirmationTimeoutInvalidatesSession(t *testing.T) {
	p := testPublisher()
	closed := make(chan struct{})
	session := testSession(&fakePublishChannel{seq: 1, publish: func(_ string, _ string, _, _ bool, _ amqp.Publishing) error { return nil }},
		make(chan amqp.Return, 1), make(chan amqp.Confirmation, 1), func() { close(closed) })
	p.setConnected(&p.conversion, session)
	err := p.publish(context.Background(), &p.conversion, "x", "y", amqp.Publishing{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v", err)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("uncertain session was not closed")
	}
	if p.conversion.session != nil {
		t.Fatal("timed out session can be reused")
	}
}

func TestCancellationBeforeWriteDoesNotPublish(t *testing.T) {
	p := testPublisher()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	called := false
	ch := &fakePublishChannel{seq: 1, onSeq: cancel, publish: func(_ string, _ string, _, _ bool, _ amqp.Publishing) error {
		called = true
		return nil
	}}
	session := testSession(ch, make(chan amqp.Return, 1), make(chan amqp.Confirmation, 1), func() {})
	p.setConnected(&p.conversion, session)
	err := p.publish(ctx, &p.conversion, "x", "y", amqp.Publishing{})
	if !errors.Is(err, context.Canceled) || called {
		t.Fatalf("err=%v published=%v", err, called)
	}
}
