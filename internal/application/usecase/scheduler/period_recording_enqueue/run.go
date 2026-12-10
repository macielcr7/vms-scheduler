package period_recording_enqueue

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	periodrecordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

const (
	sourceService           = "vms-scheduler"
	idempotencyScopeEnqueue = "scheduler.period_recording.enqueue"
)

var ErrInvalidInput = errors.New("invalid input")

type RunInput struct {
	Now time.Time
}

type RunOutput struct {
	Scanned   int
	Published int
	Skipped   int
	Failed    int
}

type RunPendingPeriodRecordings struct {
	Media                 schedulerrepo.MediaRepository
	Publisher             schedulersvc.Publisher
	Idempotency           idempotencyrepo.KeyRepository
	Clock                 appshared.Clock
	BatchLimit            uint32
	IdempotencyTTLSeconds uint32
}

func (u RunPendingPeriodRecordings) Execute(ctx context.Context, input RunInput) (RunOutput, error) {
	if u.Media == nil || u.Publisher == nil || u.Idempotency == nil {
		return RunOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}

	now := input.Now.UTC()
	if now.IsZero() {
		now = useClock(u.Clock).Now().UTC()
	}

	items, err := u.Media.ListPendingPeriodRecordings(ctx, baseRequestContext(ctx, ""), normalizeLimit(u.BatchLimit))
	if err != nil {
		return RunOutput{}, err
	}

	output := RunOutput{Scanned: len(items)}
	var itemErrors []error
	for _, item := range items {
		item = item.Normalize()
		itemOutput, itemErr := u.handleItem(ctx, item)
		output.Published += itemOutput.Published
		output.Skipped += itemOutput.Skipped
		output.Failed += itemOutput.Failed
		if itemErr != nil {
			itemErrors = append(itemErrors, fmt.Errorf("period recording %d: %w", item.ID, itemErr))
		}
	}

	return output, errors.Join(itemErrors...)
}

func (u RunPendingPeriodRecordings) handleItem(ctx context.Context, item periodrecordingentity.PeriodRecording) (RunOutput, error) {
	if item.ID == 0 || item.Status != "pending" {
		return RunOutput{Skipped: 1}, nil
	}

	idempotencyKey := fmt.Sprintf("period-recording:%d:%s", item.ID, item.ReleaseAt.UTC().Format(time.RFC3339Nano))
	rctx := baseRequestContext(ctx, idempotencyKey)

	status, _, err := u.Idempotency.AcquireIdempotencyKey(ctx, rctx, idempotencyScopeEnqueue, idempotencyKey, hashPeriodRecording(item), normalizeTTL(u.IdempotencyTTLSeconds))
	if err != nil {
		return RunOutput{Failed: 1}, err
	}

	switch status {
	case idempotencyrepo.AcquireStatusAlreadyCompleted, idempotencyrepo.AcquireStatusAlreadyInProgress:
		return RunOutput{Skipped: 1}, nil
	case idempotencyrepo.AcquireStatusAcquired:
	default:
		return RunOutput{Failed: 1}, fmt.Errorf("unexpected acquire status: %d", status)
	}

	err = u.Publisher.PublishDelayedPeriodRecording(ctx, schedulersvc.PeriodRecordingJob{
		PeriodRecordingID: item.ID,
		ReleaseAt:         item.ReleaseAt,
		CorrelationID:     rctx.CorrelationID,
	})
	if err != nil {
		_ = u.Idempotency.FailIdempotencyKey(ctx, rctx, idempotencyScopeEnqueue, rctx.IdempotencyKey, err.Error())
		return RunOutput{Failed: 1}, err
	}

	scheduled := "scheduled"
	scheduledMessage := "queued_for_release"
	if _, err := u.Media.UpdatePeriodRecordingStatus(ctx, rctx, item.ID, schedulerrepo.PeriodRecordingUpdateStatusPatch{
		Status:        &scheduled,
		StatusMessage: &scheduledMessage,
	}); err != nil {
		_ = u.Idempotency.ReleaseIdempotencyKey(ctx, rctx, idempotencyScopeEnqueue, rctx.IdempotencyKey, err.Error())
		return RunOutput{Failed: 1}, err
	}

	if err := u.Idempotency.CompleteIdempotencyKey(ctx, rctx, idempotencyScopeEnqueue, rctx.IdempotencyKey, map[string]any{
		"period_recording_id": item.ID,
		"release_at":          item.ReleaseAt.UTC().Format(time.RFC3339),
		"status":              scheduled,
	}); err != nil {
		return RunOutput{Failed: 1}, err
	}

	return RunOutput{Published: 1}, nil
}

func baseRequestContext(ctx context.Context, idempotencyKey string) requestcontext.RequestContext {
	return requestcontext.RequestContext{
		CorrelationID:  appshared.CorrelationIDFromContext(ctx),
		IdempotencyKey: idempotencyKey,
		SourceService:  sourceService,
	}.Normalize()
}

func normalizeLimit(limit uint32) uint32 {
	if limit == 0 {
		return 100
	}
	return limit
}

func normalizeTTL(ttl uint32) uint32 {
	if ttl == 0 {
		return 300
	}
	return ttl
}

func useClock(clock appshared.Clock) appshared.Clock {
	if clock == nil {
		return appshared.SystemClock{}
	}
	return clock
}

func hashPeriodRecording(item periodrecordingentity.PeriodRecording) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s", item.ID, item.ReleaseAt.UTC().Format(time.RFC3339Nano))))
	return hex.EncodeToString(sum[:])
}
