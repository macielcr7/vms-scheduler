package grpcdb

import (
	"errors"

	portscommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func MapGRPCError(err error) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return portscommon.ErrUnavailable
	}

	switch st.Code() {
	case codes.NotFound:
		return portscommon.ErrNotFound
	case codes.InvalidArgument:
		return portscommon.ErrInvalidArgument
	case codes.FailedPrecondition, codes.Aborted:
		return portscommon.ErrConflict
	case codes.Unavailable, codes.DeadlineExceeded:
		return portscommon.ErrUnavailable
	default:
		return errors.New(st.Message())
	}
}
