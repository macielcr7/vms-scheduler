package rabbitmq

import (
	"sync"
	"testing"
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

func TestPublisherObserver(t *testing.T) {
	observer := &fakeObserver{}
	publisher := NewPublisher(Config{
		URL:      "amqp://rabbitmq:5672/",
		Observer: observer,
	}, nil)

	publisher.setConnected(nil, nil)
	publisher.setDisconnected(nil)

	if len(observer.connected) != 2 {
		t.Fatalf("connected events=%d want=2", len(observer.connected))
	}
	if !observer.connected[0] || observer.connected[1] {
		t.Fatalf("unexpected connected events: %#v", observer.connected)
	}
}
