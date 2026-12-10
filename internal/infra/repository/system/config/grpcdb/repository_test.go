package grpcdb

import (
	"context"
	"testing"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

func TestNew_AssignsClient(t *testing.T) {
	client := &grpcdbshared.Client{}
	repo := New(client)
	if repo == nil || repo.client != client {
		t.Fatalf("repo=%+v", repo)
	}
}

func TestGetValue_RequiresSystemClient(t *testing.T) {
	repo := New(&grpcdbshared.Client{})

	_, err := repo.GetValue(context.Background(), requestcontext.RequestContext{}, "alerts.slack.maintenance_calendar_utc")
	if err == nil || err.Error() != "system client is required" {
		t.Fatalf("err=%v", err)
	}
}
