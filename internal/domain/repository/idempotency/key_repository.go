package idempotency

import (
	"context"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
)

type AcquireStatus int

const (
	AcquireStatusUnspecified AcquireStatus = iota
	AcquireStatusAcquired
	AcquireStatusAlreadyInProgress
	AcquireStatusAlreadyCompleted
	AcquireStatusHashMismatch
)

type KeyRepository interface {
	AcquireIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key, requestHash string, ttlSeconds uint32) (AcquireStatus, map[string]any, error)
	CompleteIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key string, response map[string]any) error
	FailIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key, errorMessage string) error
	ReleaseIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key, errorMessage string) error
}
