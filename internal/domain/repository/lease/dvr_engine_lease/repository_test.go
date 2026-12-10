package dvr_engine_lease

import (
	"context"
	"testing"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	leaseentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/lease/dvr_engine_lease"
)

type repositoryStub struct{}

func (repositoryStub) GetDvrLease(context.Context, requestcontext.RequestContext, uint64) (leaseentity.Lease, error) {
	return leaseentity.Lease{DvrID: 10, OwnerEngineID: "engine-a"}, nil
}

func (repositoryStub) CountActiveDvrLeasesByOwner(context.Context, requestcontext.RequestContext) ([]leaseentity.OwnerCount, error) {
	return []leaseentity.OwnerCount{{OwnerEngineID: "engine-a", ActiveDvrCount: 2}}, nil
}

func TestRepository_InterfaceContract(t *testing.T) {
	var repo Repository = repositoryStub{}

	lease, err := repo.GetDvrLease(context.Background(), requestcontext.RequestContext{}, 10)
	if err != nil {
		t.Fatalf("GetDvrLease error: %v", err)
	}
	if lease.DvrID != 10 || lease.OwnerEngineID != "engine-a" {
		t.Fatalf("lease=%+v", lease)
	}

	counts, err := repo.CountActiveDvrLeasesByOwner(context.Background(), requestcontext.RequestContext{})
	if err != nil {
		t.Fatalf("CountActiveDvrLeasesByOwner error: %v", err)
	}
	if len(counts) != 1 || counts[0].ActiveDvrCount != 2 {
		t.Fatalf("counts=%+v", counts)
	}
}
