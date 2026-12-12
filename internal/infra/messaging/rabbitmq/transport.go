package rabbitmq

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// boundedConn applies a fresh deadline to every socket write, including AMQP
// heartbeats and acknowledgements. AMQP's reader owns the read deadline.
type boundedConn struct {
	net.Conn
	writeTimeout time.Duration
	closeOnce    sync.Once
}

func (c *boundedConn) Write(data []byte) (int, error) {
	if err := c.Conn.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(data)
}

func (c *boundedConn) close()       { c.closeOnce.Do(func() { _ = c.Conn.Close() }) }
func (c *boundedConn) Close() error { c.close(); return nil }

func dial(ctx context.Context, cfg Config) (*amqp.Connection, *boundedConn, error) {
	// The SDK gives URI heartbeat precedence over Config. Bound it explicitly so
	// disabled or excessively long URL values cannot disable failure detection.
	brokerURL, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, nil, err
	}
	query := brokerURL.Query()
	query.Set("heartbeat", strconv.FormatInt(int64(cfg.Heartbeat/time.Second), 10))
	brokerURL.RawQuery = query.Encode()

	dialCtx, cancel := context.WithTimeout(ctx, cfg.DialTimeout)
	defer cancel()
	var transport *boundedConn
	var stop func() bool
	conn, err := amqp.DialConfig(brokerURL.String(), amqp.Config{
		Heartbeat: cfg.Heartbeat,
		Dial: func(network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(dialCtx, network, addr)
			if err != nil {
				return nil, err
			}
			transport = &boundedConn{Conn: raw, writeTimeout: cfg.WriteTimeout}
			// Also bounds TLS and AMQP negotiation, which do not accept a context.
			stop = context.AfterFunc(dialCtx, transport.close)
			return transport, nil
		},
	})
	if stop != nil {
		stop()
	}
	if err != nil || dialCtx.Err() != nil {
		if transport != nil {
			transport.close()
		}
		if dialCtx.Err() != nil {
			return nil, nil, dialCtx.Err()
		}
		return nil, nil, fmt.Errorf("rabbitmq dial: %w", err)
	}
	return conn, transport, nil
}
