package grpcdb

import (
	"errors"
	"testing"

	portscommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMapGRPCError_MapsCommonCodes(t *testing.T) {
	if got := MapGRPCError(nil); got != nil {
		t.Fatalf("MapGRPCError(nil) = %v", got)
	}
	if got := MapGRPCError(status.Error(codes.NotFound, "missing")); !errors.Is(got, portscommon.ErrNotFound) {
		t.Fatalf("not found = %v", got)
	}
	if got := MapGRPCError(status.Error(codes.InvalidArgument, "bad")); !errors.Is(got, portscommon.ErrInvalidArgument) {
		t.Fatalf("invalid argument = %v", got)
	}
	if got := MapGRPCError(status.Error(codes.Unavailable, "down")); !errors.Is(got, portscommon.ErrUnavailable) {
		t.Fatalf("unavailable = %v", got)
	}
}

func TestMapGRPCError_UsesStatusMessageForUnknownCodes(t *testing.T) {
	got := MapGRPCError(status.Error(codes.PermissionDenied, "denied"))
	if got == nil || got.Error() != "denied" {
		t.Fatalf("got = %v", got)
	}
}
