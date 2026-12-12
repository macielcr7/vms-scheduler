package rabbitmq

import (
	"context"
	"io"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Use an explicit URL or opt in with RABBITMQ_URL only for a dedicated broker.
func TestIntegrationRabbitMandatoryAndConfirmed(t *testing.T) {
	brokerURL := os.Getenv("VMS_SCHEDULER_RABBITMQ_TEST_URL")
	if brokerURL == "" && os.Getenv("VMS_SCHEDULER_RABBITMQ_TEST") == "1" {
		brokerURL = os.Getenv("RABBITMQ_URL")
	}
	if brokerURL == "" {
		t.Skip("dedicated RabbitMQ test broker not configured")
	}
	if address := os.Getenv("VMS_SCHEDULER_RABBITMQ_TEST_ADDR"); address != "" {
		parsed, err := url.Parse(brokerURL)
		if err != nil {
			t.Fatal(err)
		}
		parsed.Host = address
		brokerURL = parsed.String()
	}
	cfg := Config{URL: brokerURL, DialTimeout: 2 * time.Second, WriteTimeout: time.Second, PublishTimeout: time.Second, ReconnectDelay: 100 * time.Millisecond}.withDefaults()
	p := NewPublisher(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = p.Run(ctx); close(done) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("publisher did not stop")
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for p.Check(ctx) != nil {
		if time.Now().After(deadline) {
			t.Fatalf("publisher did not become ready: %v", p.Check(ctx))
		}
		time.Sleep(10 * time.Millisecond)
	}
	admin, transport, err := dial(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.close()
	channel, err := admin.Channel()
	if err != nil {
		t.Fatal(err)
	}
	queue, err := channel.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := "scheduler.test." + uuid.NewString()
	msg := amqp.Publishing{Body: []byte("integration test"), DeliveryMode: amqp.Persistent}
	if err := p.publish(ctx, &p.conversion, defaultExchange, key, msg); err == nil || !strings.Contains(err.Error(), "unroutable") {
		t.Fatalf("unroutable publish returned %v", err)
	}
	if err := channel.QueueBind(queue.Name, key, defaultExchange, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := p.publish(ctx, &p.conversion, defaultExchange, key, msg); err != nil {
		t.Fatal(err)
	}
	delivery, ok, err := channel.Get(queue.Name, false)
	if err != nil || !ok {
		t.Fatalf("get ok=%v err=%v", ok, err)
	}
	if string(delivery.Body) != string(msg.Body) {
		t.Fatalf("wrong body %q", delivery.Body)
	}
	if err := delivery.Ack(false); err != nil {
		t.Fatal(err)
	}
}
