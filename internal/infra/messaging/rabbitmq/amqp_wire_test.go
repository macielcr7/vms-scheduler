package rabbitmq

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// This minimal broker exercises the SDK's real frame decoder, including the
// ordering of a basic.return and its subsequent publisher confirmation.
func TestUnroutableAndSubsequentRoutedPublishOverAMQP(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serverDone := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			defer conn.Close()
			err = serveTestBroker(conn, nil, nil)
		}
		serverDone <- err
	}()

	p := NewPublisher(Config{URL: "amqp://guest:guest@" + listener.Addr().String() + "/", DialTimeout: time.Second, PublishTimeout: time.Second}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	conn, transport, err := dial(ctx, p.cfg)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	clientDone := make(chan error, 1)
	go func() { clientDone <- p.runConnected(ctx, &p.conversion, conn, transport) }()
	defer func() {
		cancel()
		select {
		case <-clientDone:
		case <-time.After(time.Second):
			t.Error("client did not stop")
		}
		select {
		case err := <-serverDone:
			if err != nil && !errors.Is(err, io.EOF) {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("server did not stop")
		}
	}()
	deadline := time.Now().Add(time.Second)
	for {
		p.mu.RLock()
		ready := p.conversion.session != nil
		p.mu.RUnlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("publisher did not become ready")
		}
		time.Sleep(time.Millisecond)
	}
	if err := p.publish(ctx, &p.conversion, "vms.convert", "convert.recording", amqp.Publishing{Body: []byte("unroutable")}); err == nil || !strings.Contains(err.Error(), "unroutable") {
		t.Fatalf("first publish=%v", err)
	}
	if err := p.publish(ctx, &p.conversion, "vms.convert", "convert.recording", amqp.Publishing{Body: []byte("routed")}); err != nil {
		t.Fatalf("second publish=%v", err)
	}
}

func TestRealSDKPublishStopsWhenBrokerStopsReading(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	stall, started := make(chan struct{}), make(chan struct{})
	serverDone := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			defer conn.Close()
			err = serveTestBroker(conn, stall, started)
		}
		serverDone <- err
	}()
	p := NewPublisher(Config{URL: "amqp://guest:guest@" + listener.Addr().String() + "/", DialTimeout: time.Second, WriteTimeout: 2 * time.Second, PublishTimeout: 100 * time.Millisecond}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	conn, transport, err := dial(ctx, p.cfg)
	if err != nil {
		cancel()
		close(stall)
		t.Fatal(err)
	}
	if err := transport.Conn.(*net.TCPConn).SetWriteBuffer(1024); err != nil {
		cancel()
		transport.close()
		close(stall)
		t.Fatal(err)
	}
	clientDone := make(chan error, 1)
	go func() { clientDone <- p.runConnected(ctx, &p.conversion, conn, transport) }()
	defer func() {
		close(stall)
		cancel()
		select {
		case <-clientDone:
		case <-time.After(time.Second):
			t.Error("client did not stop")
		}
		select {
		case err := <-serverDone:
			if err != nil && !errors.Is(err, io.EOF) {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("server did not stop")
		}
	}()
	deadline := time.Now().Add(time.Second)
	for {
		p.mu.RLock()
		ready := p.conversion.session != nil
		p.mu.RUnlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("publisher did not become ready")
		}
		time.Sleep(time.Millisecond)
	}
	result := make(chan error, 1)
	go func() {
		result <- p.publish(ctx, &p.conversion, "vms.convert", "convert.recording", amqp.Publishing{Body: make([]byte, 4<<20)})
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("broker did not receive publish method")
	}
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("publish error=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked SDK write did not stop")
	}
	p.mu.RLock()
	ready := p.conversion.session != nil
	p.mu.RUnlock()
	if ready {
		t.Fatal("stalled connection remained available")
	}
}

type wireFrame struct {
	kind    byte
	channel uint16
	payload []byte
}

func readWireFrame(r io.Reader) (wireFrame, error) {
	var header [7]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return wireFrame{}, err
	}
	length := binary.BigEndian.Uint32(header[3:])
	if length > 1<<20 {
		return wireFrame{}, fmt.Errorf("oversized frame %d", length)
	}
	payload := make([]byte, length+1)
	if _, err := io.ReadFull(r, payload); err != nil {
		return wireFrame{}, err
	}
	if payload[length] != 0xce {
		return wireFrame{}, errors.New("invalid frame end")
	}
	return wireFrame{header[0], binary.BigEndian.Uint16(header[1:]), payload[:length]}, nil
}

func writeWireFrame(w io.Writer, frame wireFrame) error {
	var header [7]byte
	header[0] = frame.kind
	binary.BigEndian.PutUint16(header[1:3], frame.channel)
	binary.BigEndian.PutUint32(header[3:7], uint32(len(frame.payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if _, err := w.Write(frame.payload); err != nil {
		return err
	}
	_, err := w.Write([]byte{0xce})
	return err
}

func wireMethod(channel, class, method uint16, body []byte) wireFrame {
	payload := make([]byte, 4, len(body)+4)
	binary.BigEndian.PutUint16(payload[:2], class)
	binary.BigEndian.PutUint16(payload[2:4], method)
	return wireFrame{1, channel, append(payload, body...)}
}

func wireShort(value string) []byte { return append([]byte{byte(len(value))}, []byte(value)...) }
func wireLong(value string) []byte {
	result := make([]byte, 4)
	binary.BigEndian.PutUint32(result, uint32(len(value)))
	return append(result, []byte(value)...)
}

func serveTestBroker(conn net.Conn, stall <-chan struct{}, started chan<- struct{}) error {
	header := make([]byte, 8)
	if _, err := io.ReadFull(conn, header); err != nil {
		return err
	}
	if !bytes.Equal(header, []byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1}) {
		return fmt.Errorf("invalid protocol header: %v", header)
	}
	start := append([]byte{0, 9, 0, 0, 0, 0}, wireLong("PLAIN")...)
	start = append(start, wireLong("en_US")...)
	if err := writeWireFrame(conn, wireMethod(0, 10, 10, start)); err != nil {
		return err
	}
	if _, err := readWireFrame(conn); err != nil {
		return err
	} // connection.start-ok
	if err := writeWireFrame(conn, wireMethod(0, 10, 30, []byte{0x07, 0xff, 0, 2, 0, 0, 0, 10})); err != nil {
		return err
	}
	if _, err := readWireFrame(conn); err != nil {
		return err
	} // connection.tune-ok
	if _, err := readWireFrame(conn); err != nil {
		return err
	} // connection.open
	if err := writeWireFrame(conn, wireMethod(0, 10, 41, []byte{0})); err != nil {
		return err
	}
	var published uint64
	for {
		frame, err := readWireFrame(conn)
		if err != nil {
			return err
		}
		if frame.kind == 8 {
			continue
		}
		if frame.kind != 1 || len(frame.payload) < 4 {
			return errors.New("expected method")
		}
		class, method := binary.BigEndian.Uint16(frame.payload[:2]), binary.BigEndian.Uint16(frame.payload[2:4])
		var response wireFrame
		switch {
		case class == 20 && method == 10:
			response = wireMethod(frame.channel, 20, 11, []byte{0, 0, 0, 0})
		case class == 40 && method == 10:
			response = wireMethod(frame.channel, 40, 11, nil)
		case class == 50 && method == 10:
			response = wireMethod(frame.channel, 50, 11, make([]byte, 9))
		case class == 50 && method == 20:
			response = wireMethod(frame.channel, 50, 21, nil)
		case class == 85 && method == 10:
			response = wireMethod(frame.channel, 85, 11, nil)
		case class == 60 && method == 40:
			if frame.payload[len(frame.payload)-1]&1 == 0 {
				return errors.New("publish was not mandatory")
			}
			if stall != nil {
				close(started)
				<-stall
				return nil
			}
			content, err := readWireFrame(conn)
			if err != nil {
				return err
			}
			if content.kind != 2 || len(content.payload) < 12 {
				return errors.New("missing content header")
			}
			remaining := binary.BigEndian.Uint64(content.payload[4:12])
			var bodies []wireFrame
			for remaining > 0 {
				body, err := readWireFrame(conn)
				if err != nil {
					return err
				}
				if body.kind != 3 || uint64(len(body.payload)) > remaining {
					return errors.New("invalid body")
				}
				remaining -= uint64(len(body.payload))
				bodies = append(bodies, body)
			}
			published++
			if published == 1 {
				ret := append([]byte{1, 56}, wireShort("NO_ROUTE")...)
				ret = append(ret, wireShort("vms.convert")...)
				ret = append(ret, wireShort("convert.recording")...)
				if err := writeWireFrame(conn, wireMethod(frame.channel, 60, 50, ret)); err != nil {
					return err
				}
				if err := writeWireFrame(conn, content); err != nil {
					return err
				}
				for _, body := range bodies {
					if err := writeWireFrame(conn, body); err != nil {
						return err
					}
				}
			}
			ack := make([]byte, 9)
			binary.BigEndian.PutUint64(ack, published)
			response = wireMethod(frame.channel, 60, 80, ack)
		default:
			return fmt.Errorf("unexpected method %d:%d", class, method)
		}
		if err := writeWireFrame(conn, response); err != nil {
			return err
		}
	}
}
