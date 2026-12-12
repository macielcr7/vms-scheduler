package rabbitmq

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestWriteTimeoutStopsBrokerThatDoesNotRead(t *testing.T) {
	client, broker := net.Pipe()
	defer broker.Close()
	transport := &boundedConn{Conn: client, writeTimeout: 25 * time.Millisecond}
	defer transport.close()
	start := time.Now()
	_, err := transport.Write([]byte("blocked"))
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("write error=%v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("write did not time out")
	}
}

func TestDialBoundsUnresponsiveHandshakeAndCancellation(t *testing.T) {
	for _, cancelEarly := range []bool{false, true} {
		t.Run(map[bool]string{false: "timeout", true: "cancellation"}[cancelEarly], func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			accepted := make(chan net.Conn, 1)
			go func() {
				conn, err := listener.Accept()
				if err == nil {
					accepted <- conn
				}
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if cancelEarly {
				timer := time.AfterFunc(15*time.Millisecond, cancel)
				defer timer.Stop()
			}
			cfg := (Config{URL: "amqp://guest:guest@" + listener.Addr().String() + "/", DialTimeout: 40 * time.Millisecond}).withDefaults()
			started := time.Now()
			_, _, err = dial(ctx, cfg)
			if cancelEarly && !errors.Is(err, context.Canceled) {
				t.Fatalf("dial err=%v", err)
			}
			if !cancelEarly && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("dial err=%v", err)
			}
			if time.Since(started) > time.Second {
				t.Fatal("handshake ignored deadline")
			}
			select {
			case conn := <-accepted:
				conn.Close()
			case <-time.After(time.Second):
				t.Fatal("connection was not accepted")
			}
		})
	}
}

func TestUnavailableBrokerDoesNotBecomeReady(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	p := NewPublisher(Config{URL: "amqp://guest:guest@" + address + "/", DialTimeout: 100 * time.Millisecond, ReconnectDelay: time.Second}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = p.Run(ctx); close(done) }()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		p.mu.RLock()
		failed := p.conversion.lastErr != "" && p.release.lastErr != ""
		p.mu.RUnlock()
		if failed {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := p.Check(context.Background()); err == nil {
		t.Fatal("unavailable broker became ready")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("publisher did not stop")
	}
}
