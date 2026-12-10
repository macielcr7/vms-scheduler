package grpcdb

import (
	"context"
	"fmt"

	leasepb "github.com/macielcr7/vms-proto-go/gen/database/lease"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	leaseentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/lease/dvr_engine_lease"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

type Repository struct {
	client *grpcdbshared.Client
}

func New(client *grpcdbshared.Client) *Repository {
	return &Repository{client: client}
}

func (r *Repository) GetDvrLease(ctx context.Context, rctx requestcontext.RequestContext, dvrID uint64) (leaseentity.Lease, error) {
	if r.client == nil || r.client.Lease == nil {
		return leaseentity.Lease{}, fmt.Errorf("lease client is required")
	}

	resp, err := r.client.Lease.GetDvrLease(ctx, &leasepb.GetDvrLeaseRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		DvrId:   dvrID,
	})
	if err != nil {
		return leaseentity.Lease{}, grpcdbshared.MapGRPCError(err)
	}
	if resp.GetLease() == nil {
		return leaseentity.Lease{}, fmt.Errorf("missing lease in response")
	}
	return leaseentity.Lease{
		DvrID:               resp.GetLease().GetDvrId(),
		OwnerEngineID:       resp.GetLease().GetOwnerEngineId(),
		OwnerAddr:           resp.GetLease().GetOwnerAddr(),
		FencingToken:        resp.GetLease().GetFencingToken(),
		RemainingTTLSeconds: resp.GetLease().GetRemainingTtlSeconds(),
		Expired:             resp.GetLease().GetExpired(),
	}, nil
}

func (r *Repository) CountActiveDvrLeasesByOwner(ctx context.Context, rctx requestcontext.RequestContext) ([]leaseentity.OwnerCount, error) {
	if r.client == nil || r.client.Lease == nil {
		return nil, fmt.Errorf("lease client is required")
	}

	resp, err := r.client.Lease.CountActiveDvrLeasesByOwner(ctx, &leasepb.CountActiveDvrLeasesByOwnerRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}

	items := make([]leaseentity.OwnerCount, 0, len(resp.GetCounts()))
	for _, item := range resp.GetCounts() {
		if item == nil {
			continue
		}
		items = append(items, leaseentity.OwnerCount{
			OwnerEngineID:  item.GetOwnerEngineId(),
			OwnerAddr:      item.GetOwnerAddr(),
			ActiveDvrCount: item.GetActiveDvrCount(),
		})
	}
	return items, nil
}
