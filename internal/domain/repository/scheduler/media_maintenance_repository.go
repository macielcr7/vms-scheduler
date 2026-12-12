package scheduler

import (
	"context"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
)

type MediaMaintenancePage[T any] struct {
	Items                   []T
	OldestBacklogAgeSeconds uint64
}

type ConversionReconcileCandidate struct {
	Job            conversioncandidate.Candidate
	StartedAt      time.Time
	LeaseExpiresAt time.Time
}

type ConversionReconcileRepository interface {
	ListConversionReconcileCandidates(ctx context.Context, rctx requestcontext.RequestContext, mediaType string, includePending bool, afterID uint64, limit uint32) (MediaMaintenancePage[ConversionReconcileCandidate], error)
	PrepareConversionReconcile(ctx context.Context, rctx requestcontext.RequestContext, candidate ConversionReconcileCandidate, queue bool) (generation uint64, applied bool, err error)
}

type MediaMaintenanceCursor struct {
	ReadyAtUnixSeconds uint64
	MediaID            uint64
}

type RetentionCandidate struct {
	ReadyAtUnixSeconds   uint64
	MediaType            string
	MediaID              uint64
	ConversionStatus     string
	ConversionGeneration uint64
	Attempt              uint64
}

type RetentionReservation struct {
	Media   cleanupcandidate.Candidate
	Attempt uint64
}

type RetentionRepository interface {
	ListRetentionCandidates(ctx context.Context, rctx requestcontext.RequestContext, mediaType string, defaultRetentionDays uint32, after MediaMaintenanceCursor, limit uint32) (MediaMaintenancePage[RetentionCandidate], error)
	ReserveRetention(ctx context.Context, rctx requestcontext.RequestContext, candidate RetentionCandidate, defaultRetentionDays uint32) (RetentionReservation, error)
	FinishRetention(ctx context.Context, rctx requestcontext.RequestContext, reservation RetentionReservation) (bool, error)
}
