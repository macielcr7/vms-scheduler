package grpcdb

import (
	"context"

	idempotencypb "github.com/macielcr7/vms-proto-go/gen/database/idempotency"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/protobuf/types/known/structpb"
)

type Repository struct {
	client *grpcdbshared.Client
}

func New(client *grpcdbshared.Client) *Repository {
	return &Repository{client: client}
}

func (r *Repository) AcquireIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key, requestHash string, ttlSeconds uint32) (idempotencyrepo.AcquireStatus, map[string]any, error) {
	resp, err := r.client.Idempotency.AcquireIdempotencyKey(ctx, &idempotencypb.AcquireIdempotencyKeyRequest{
		Context:        grpcdbshared.ToCommonRequestContext(rctx),
		Scope:          scope,
		IdempotencyKey: key,
		RequestHash:    requestHash,
		TtlSeconds:     ttlSeconds,
	})
	if err != nil {
		return idempotencyrepo.AcquireStatusUnspecified, nil, grpcdbshared.MapGRPCError(err)
	}
	var cached map[string]any
	if resp != nil && resp.CachedResponse != nil {
		cached = resp.CachedResponse.AsMap()
	}
	return toAcquireStatus(resp.GetStatus()), cached, nil
}

func (r *Repository) CompleteIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key string, response map[string]any) error {
	payload, err := structpb.NewStruct(response)
	if err != nil {
		return err
	}
	_, err = r.client.Idempotency.CompleteIdempotencyKey(ctx, &idempotencypb.CompleteIdempotencyKeyRequest{
		Context:        grpcdbshared.ToCommonRequestContext(rctx),
		Scope:          scope,
		IdempotencyKey: key,
		ResponseJson:   payload,
	})
	return grpcdbshared.MapGRPCError(err)
}

func (r *Repository) FailIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key, errorMessage string) error {
	_, err := r.client.Idempotency.FailIdempotencyKey(ctx, &idempotencypb.FailIdempotencyKeyRequest{
		Context:        grpcdbshared.ToCommonRequestContext(rctx),
		Scope:          scope,
		IdempotencyKey: key,
		ErrorMessage:   errorMessage,
	})
	return grpcdbshared.MapGRPCError(err)
}

func (r *Repository) ReleaseIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key, errorMessage string) error {
	_, err := r.client.Idempotency.ReleaseIdempotencyKey(ctx, &idempotencypb.ReleaseIdempotencyKeyRequest{
		Context:        grpcdbshared.ToCommonRequestContext(rctx),
		Scope:          scope,
		IdempotencyKey: key,
		ErrorMessage:   errorMessage,
	})
	return grpcdbshared.MapGRPCError(err)
}

func toAcquireStatus(value idempotencypb.AcquireStatus) idempotencyrepo.AcquireStatus {
	switch value {
	case idempotencypb.AcquireStatus_ACQUIRE_STATUS_ACQUIRED:
		return idempotencyrepo.AcquireStatusAcquired
	case idempotencypb.AcquireStatus_ACQUIRE_STATUS_ALREADY_IN_PROGRESS:
		return idempotencyrepo.AcquireStatusAlreadyInProgress
	case idempotencypb.AcquireStatus_ACQUIRE_STATUS_ALREADY_COMPLETED:
		return idempotencyrepo.AcquireStatusAlreadyCompleted
	case idempotencypb.AcquireStatus_ACQUIRE_STATUS_HASH_MISMATCH:
		return idempotencyrepo.AcquireStatusHashMismatch
	default:
		return idempotencyrepo.AcquireStatusUnspecified
	}
}

var _ idempotencyrepo.KeyRepository = (*Repository)(nil)
