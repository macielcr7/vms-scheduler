package grpcdb

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
)

func TestDial_ReturnsConnectionAndClients(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	server := grpc.NewServer()
	defer server.Stop()
	go func() { _ = server.Serve(lis) }()
	defer lis.Close()

	result, err := Dial(context.Background(), lis.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("Dial() error = %v", err)
	}
	defer result.Conn.Close()

	if result.Conn == nil || result.Client == nil {
		t.Fatalf("result = %#v", result)
	}
	if result.Client.Core == nil || result.Client.Idempotency == nil || result.Client.Lease == nil || result.Client.Media == nil || result.Client.System == nil {
		t.Fatalf("client = %#v", result.Client)
	}
}
