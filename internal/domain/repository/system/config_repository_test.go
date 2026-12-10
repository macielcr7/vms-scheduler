package system

import (
	"context"
	"testing"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
)

type configRepositoryStub struct{}

func (configRepositoryStub) GetValue(context.Context, requestcontext.RequestContext, string) (string, error) {
	return "value", nil
}

func TestConfigRepository_InterfaceContract(t *testing.T) {
	var repo ConfigRepository = configRepositoryStub{}

	value, err := repo.GetValue(context.Background(), requestcontext.RequestContext{}, "engine.rebalance.draining_engine_ids")
	if err != nil {
		t.Fatalf("GetValue error: %v", err)
	}
	if value != "value" {
		t.Fatalf("value=%q", value)
	}
}
