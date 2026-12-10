package engine_rebalance

import (
	"context"
	"testing"

	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	leaseentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/lease/dvr_engine_lease"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
)

type leaseRepoStub struct {
	items []leaseentity.OwnerCount
	err   error
}

func (s leaseRepoStub) GetDvrLease(context.Context, requestcontext.RequestContext, uint64) (leaseentity.Lease, error) {
	return leaseentity.Lease{}, nil
}

func (s leaseRepoStub) CountActiveDvrLeasesByOwner(context.Context, requestcontext.RequestContext) ([]leaseentity.OwnerCount, error) {
	return s.items, s.err
}

type directoryStub struct {
	targets []routingservice.EngineTarget
}

func (s directoryStub) ListReady(context.Context) ([]routingservice.EngineTarget, error) {
	return s.targets, nil
}

type alertRepoStub struct {
	inputs []systemrepo.UpsertAlertInput
}

func (s *alertRepoStub) Upsert(_ context.Context, _ requestcontext.RequestContext, input systemrepo.UpsertAlertInput) error {
	s.inputs = append(s.inputs, input)
	return nil
}

func TestRunEngineRebalanceAnalysis_SkipsWhenBelowThreshold(t *testing.T) {
	alerts := &alertRepoStub{}
	uc := RunEngineRebalanceAnalysis{
		Leases: leaseRepoStub{items: []leaseentity.OwnerCount{
			{OwnerEngineID: "engine-a", ActiveDvrCount: 4},
			{OwnerEngineID: "engine-b", ActiveDvrCount: 3},
		}},
		Directory:           directoryStub{targets: []routingservice.EngineTarget{{EngineID: "engine-a"}, {EngineID: "engine-b"}}},
		Alerts:              alerts,
		MinimumActiveLeases: 4,
		MinimumSkew:         2,
	}

	out, err := uc.Execute(context.Background(), RunInput{})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if out.Imbalanced {
		t.Fatalf("expected balanced output=%+v", out)
	}
	if len(alerts.inputs) != 0 {
		t.Fatalf("expected no alerts, got %d", len(alerts.inputs))
	}
}

func TestRunEngineRebalanceAnalysis_EmitsAlertOnSkew(t *testing.T) {
	alerts := &alertRepoStub{}
	uc := RunEngineRebalanceAnalysis{
		Leases: leaseRepoStub{items: []leaseentity.OwnerCount{
			{OwnerEngineID: "engine-a", ActiveDvrCount: 9},
			{OwnerEngineID: "engine-b", ActiveDvrCount: 1},
		}},
		Directory:           directoryStub{targets: []routingservice.EngineTarget{{EngineID: "engine-a"}, {EngineID: "engine-b"}}},
		Alerts:              alerts,
		MinimumActiveLeases: 4,
		MinimumSkew:         3,
	}

	out, err := uc.Execute(context.Background(), RunInput{})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if !out.Imbalanced {
		t.Fatalf("expected imbalance output=%+v", out)
	}
	if out.HotEngineID != "engine-a" || out.ColdEngineID != "engine-b" || out.MaxSkew != 8 {
		t.Fatalf("unexpected output=%+v", out)
	}
	if len(alerts.inputs) != 1 {
		t.Fatalf("expected 1 alert, got %d", len(alerts.inputs))
	}
	if alerts.inputs[0].AlertType != "ENGINE_REBALANCE_RECOMMENDED" {
		t.Fatalf("unexpected alert type=%q", alerts.inputs[0].AlertType)
	}
}

func TestRunEngineRebalanceAnalysis_TracksOrphanLeases(t *testing.T) {
	uc := RunEngineRebalanceAnalysis{
		Leases: leaseRepoStub{items: []leaseentity.OwnerCount{
			{OwnerEngineID: "engine-a", ActiveDvrCount: 2},
			{OwnerEngineID: "engine-old", ActiveDvrCount: 5},
		}},
		Directory:           directoryStub{targets: []routingservice.EngineTarget{{EngineID: "engine-a"}, {EngineID: "engine-b"}}},
		MinimumActiveLeases: 1,
		MinimumSkew:         1,
	}

	out, err := uc.Execute(context.Background(), RunInput{})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if out.OrphanLeases != 5 {
		t.Fatalf("expected orphan leases=5 got %d", out.OrphanLeases)
	}
}
