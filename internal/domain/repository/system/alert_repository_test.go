package system

import (
	"context"
	"testing"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
)

type alertRepositoryStub struct{}

func (alertRepositoryStub) Upsert(context.Context, requestcontext.RequestContext, UpsertAlertInput) error {
	return nil
}

func TestAlertRepositoryInterfaceContract(t *testing.T) {
	t.Parallel()

	var repo AlertRepository = alertRepositoryStub{}
	err := repo.Upsert(context.Background(), requestcontext.RequestContext{}, UpsertAlertInput{
		AlertType: "ENGINE_REBALANCE_RECOMMENDED",
		Severity:  AlertSeverityHigh,
	})
	if err != nil {
		t.Fatalf("Upsert error: %v", err)
	}
}
