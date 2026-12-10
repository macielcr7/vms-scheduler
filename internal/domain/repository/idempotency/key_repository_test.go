package idempotency

import (
	"context"
	"testing"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
)

type keyRepositoryStub struct{}

func (keyRepositoryStub) AcquireIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, string, uint32) (AcquireStatus, map[string]any, error) {
	return AcquireStatusAcquired, map[string]any{"ok": true}, nil
}

func (keyRepositoryStub) CompleteIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, map[string]any) error {
	return nil
}

func (keyRepositoryStub) FailIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, string) error {
	return nil
}

func (keyRepositoryStub) ReleaseIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, string) error {
	return nil
}

func TestKeyRepositoryInterfaceContract(t *testing.T) {
	t.Parallel()

	var repo KeyRepository = keyRepositoryStub{}
	statusValue, cached, err := repo.AcquireIdempotencyKey(context.Background(), requestcontext.RequestContext{}, "recording", "key-1", "hash-1", 60)
	if err != nil {
		t.Fatalf("AcquireIdempotencyKey error: %v", err)
	}
	if statusValue != AcquireStatusAcquired || cached["ok"] != true {
		t.Fatalf("status=%v cached=%v", statusValue, cached)
	}
}
