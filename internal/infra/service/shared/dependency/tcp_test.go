package dependency

import (
	"context"
	"net"
	"testing"
)

func TestTCPCheckerCheck_RequiresPort(t *testing.T) {
	checker := NewTCPChecker("rabbitmq", "localhost")

	err := checker.Check(context.Background())
	if err == nil || err.Error() != "missing port" {
		t.Fatalf("err = %v", err)
	}
}

func TestTCPCheckerCheck_SucceedsForReachableAddress(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	defer lis.Close()

	checker := NewTCPChecker("rabbitmq", lis.Addr().String())
	if err := checker.Check(context.Background()); err != nil {
		t.Fatalf("Check() error = %v", err)
	}
}
