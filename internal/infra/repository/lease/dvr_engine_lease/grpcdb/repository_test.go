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

func TestGetDvrLease_RequiresLeaseClient(t *testing.T) {
	repo := New(&grpcdbshared.Client{})

	_, err := repo.GetDvrLease(context.Background(), requestcontext.RequestContext{}, 1)
	if err == nil || err.Error() != "lease client is required" {
		t.Fatalf("err=%v", err)
	}
}

func TestCountActiveDvrLeasesByOwner_RequiresLeaseClient(t *testing.T) {
	repo := New(&grpcdbshared.Client{})

	_, err := repo.CountActiveDvrLeasesByOwner(context.Background(), requestcontext.RequestContext{})
	if err == nil || err.Error() != "lease client is required" {
		t.Fatalf("err=%v", err)
	}
}
