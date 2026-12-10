package dvr_engine_lease

import (
	"context"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	leaseentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/lease/dvr_engine_lease"
)

type Repository interface {
	GetDvrLease(ctx context.Context, rctx requestcontext.RequestContext, dvrID uint64) (leaseentity.Lease, error)
	CountActiveDvrLeasesByOwner(ctx context.Context, rctx requestcontext.RequestContext) ([]leaseentity.OwnerCount, error)
}
