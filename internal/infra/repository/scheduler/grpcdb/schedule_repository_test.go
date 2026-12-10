package grpcdb

import (
	"context"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

func TestNewScheduleRepository_AssignsClient(t *testing.T) {
	client := &grpcdbshared.Client{}
	repo := NewScheduleRepository(client)
	if repo == nil || repo.client != client {
		t.Fatalf("repo=%+v", repo)
	}
}

func TestListDue_RequiresMediaClient(t *testing.T) {
	repo := NewScheduleRepository(&grpcdbshared.Client{})

	_, err := repo.ListDue(context.Background(), requestcontext.RequestContext{}, time.Now(), 10)
	if err == nil || err.Error() != "media client is required" {
		t.Fatalf("err=%v", err)
	}
}

func TestUpdateRun_RequiresMediaClient(t *testing.T) {
	repo := NewScheduleRepository(&grpcdbshared.Client{})

	err := repo.UpdateRun(context.Background(), requestcontext.RequestContext{}, 1, nil, time.Now())
	if err == nil || err.Error() != "media client is required" {
		t.Fatalf("err=%v", err)
	}
}
