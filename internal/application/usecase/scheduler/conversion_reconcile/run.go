package conversion_reconcile

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

const (
	sourceService             = "vms-scheduler"
	idempotencyScopeReconcile = "scheduler.reconcile_convert"
	keyAutoConversionEnabled  = "media.auto_conversion_enabled"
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

type RunConversionReconcile struct {
	Media                 schedulerrepo.MediaRepository
	System                systemrepo.ConfigRepository
	FileStore             schedulersvc.FileStore
	Publisher             schedulersvc.Publisher
	Idempotency           idempotencyrepo.KeyRepository
	Alerts                systemrepo.AlertRepository
	Clock                 appshared.Clock
	BatchLimit            uint32
	IdempotencyTTLSeconds uint32
}

func (u RunConversionReconcile) Execute(ctx context.Context, input RunInput) (RunOutput, error) {
	if u.Media == nil || u.System == nil || u.FileStore == nil || u.Publisher == nil || u.Idempotency == nil {
		return RunOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}

	now := input.Now.UTC()
	if now.IsZero() {
		now = useClock(u.Clock).Now().UTC()
	}

	autoEnabled, err := u.readAutoConversionEnabled(ctx, baseRequestContext(ctx, ""))
	if err != nil {
		return RunOutput{}, err
	}

	items, err := u.Media.ListPendingConversion(ctx, baseRequestContext(ctx, ""), statusesForRun(autoEnabled), normalizeLimit(u.BatchLimit))
	if err != nil {
		return RunOutput{}, err
	}

	output := RunOutput{Scanned: len(items)}
	var itemErrors []error
	for _, candidate := range items {
		itemOutput, itemErr := u.handleCandidate(ctx, candidate, now)
		output.Published += itemOutput.Published
		output.Skipped += itemOutput.Skipped
		output.Failed += itemOutput.Failed
		if itemErr != nil {
			itemErrors = append(itemErrors, fmt.Errorf("%s:%d: %w", candidate.MediaType, candidate.MediaID, itemErr))
		}
	}

	return output, errors.Join(itemErrors...)
}

func (u RunConversionReconcile) handleCandidate(ctx context.Context, candidate conversioncandidate.Candidate, now time.Time) (RunOutput, error) {
	idempotencyKey := buildBucketKey(candidate, now)
	rctx := baseRequestContext(ctx, idempotencyKey)

	status, _, err := u.Idempotency.AcquireIdempotencyKey(ctx, rctx, idempotencyScopeReconcile, idempotencyKey, hashCandidate(candidate), normalizeTTL(u.IdempotencyTTLSeconds))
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

	sourceExists, err := u.FileStore.Exists(ctx, candidate.SourceFilePath)
	if err != nil {
		u.emitStorageWarning(ctx, candidate, "source_exists", err)
		return u.finalizeFailure(ctx, rctx, candidate, err)
	}
	targetExists, err := u.FileStore.Exists(ctx, candidate.TargetFilePath)
	if err != nil {
		u.emitStorageWarning(ctx, candidate, "target_exists", err)
		return u.finalizeFailure(ctx, rctx, candidate, err)
	}

	if !sourceExists && !targetExists {
		u.emitMediaMissing(ctx, candidate, "source and target files are missing during conversion reconcile")
		if err := u.Idempotency.CompleteIdempotencyKey(ctx, rctx, idempotencyScopeReconcile, rctx.IdempotencyKey, map[string]any{
			"status": "skipped",
			"reason": "source_and_target_missing",
		}); err != nil {
			return RunOutput{Failed: 1}, err
		}
		return RunOutput{Skipped: 1}, nil
	}

	if err := u.Publisher.PublishConversion(ctx, candidate); err != nil {
		return u.finalizeFailure(ctx, rctx, candidate, err)
	}
	if err := u.Idempotency.CompleteIdempotencyKey(ctx, rctx, idempotencyScopeReconcile, rctx.IdempotencyKey, map[string]any{
		"status":     "published",
		"media_type": candidate.MediaType,
		"media_id":   candidate.MediaID,
	}); err != nil {
		return RunOutput{Failed: 1}, err
	}
	if candidate.ConversionStatus != "queued" {
		if err := u.Media.MarkConversionQueued(appshared.DetachContext(ctx), baseRequestContext(ctx, ""), candidate); err != nil && !errors.Is(err, repositorycommon.ErrConflict) {
			return RunOutput{Published: 1}, err
		}
	}
	return RunOutput{Published: 1}, nil
}

func (u RunConversionReconcile) finalizeFailure(ctx context.Context, rctx requestcontext.RequestContext, candidate conversioncandidate.Candidate, err error) (RunOutput, error) {
	failErr := u.Idempotency.FailIdempotencyKey(ctx, rctx, idempotencyScopeReconcile, rctx.IdempotencyKey, err.Error())
	if failErr != nil {
		return RunOutput{Failed: 1}, errors.Join(err, failErr)
	}
	return RunOutput{Failed: 1}, err
}

func (u RunConversionReconcile) readAutoConversionEnabled(ctx context.Context, rctx requestcontext.RequestContext) (bool, error) {
	value, err := u.System.GetValue(ctx, rctx, keyAutoConversionEnabled)
	switch {
	case err == nil:
	case errors.Is(err, repositorycommon.ErrNotFound):
		return true, nil
	default:
		return false, err
	}

	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "true", "1", "yes", "on":
		return true, nil
	case "false", "0", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("invalid %s: %q", keyAutoConversionEnabled, value)
	}
}

func statusesForRun(autoEnabled bool) []string {
	if autoEnabled {
		return []string{"pending", "queued"}
	}
	return []string{"queued"}
}

func baseRequestContext(ctx context.Context, idempotencyKey string) requestcontext.RequestContext {
	return requestcontext.RequestContext{
		CorrelationID:  appshared.CorrelationIDFromContext(ctx),
		IdempotencyKey: idempotencyKey,
		SourceService:  sourceService,
	}
}

func buildBucketKey(candidate conversioncandidate.Candidate, now time.Time) string {
	bucket := now.UTC().Truncate(5 * time.Minute)
	return fmt.Sprintf("%s:%d:%d:%s", candidate.MediaType, candidate.MediaID, candidate.ConversionGeneration, bucket.Format(time.RFC3339))
}

func hashCandidate(candidate conversioncandidate.Candidate) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%s|%s", candidate.MediaType, candidate.MediaID, candidate.SourceFilePath, candidate.TargetFilePath)))
	return hex.EncodeToString(sum[:])
}

func normalizeTTL(ttl uint32) uint32 {
	if ttl == 0 {
		return 10 * 60
	}
	return ttl
}

func normalizeLimit(limit uint32) uint32 {
	if limit == 0 {
		return 100
	}
	return limit
}

func useClock(clock appshared.Clock) appshared.Clock {
	if clock == nil {
		return appshared.SystemClock{}
	}
	return clock
}

func (u RunConversionReconcile) emitMediaMissing(ctx context.Context, candidate conversioncandidate.Candidate, reason string) {
	if u.Alerts == nil {
		return
	}
	_ = u.Alerts.Upsert(ctx, baseRequestContext(ctx, ""), systemrepo.UpsertAlertInput{
		AlertType:    "MEDIA_MISSING",
		Severity:     systemrepo.AlertSeverityMedium,
		Title:        "Media missing",
		Message:      fmt.Sprintf("media %s %d is missing: %s", resourceTypeFromCandidate(candidate.MediaType), candidate.MediaID, strings.TrimSpace(reason)),
		Source:       sourceService,
		ResourceType: resourceTypeFromCandidate(candidate.MediaType),
		ResourceID:   candidate.MediaID,
	})
}

func (u RunConversionReconcile) emitStorageWarning(ctx context.Context, candidate conversioncandidate.Candidate, operation string, err error) {
	if u.Alerts == nil || err == nil {
		return
	}
	_ = u.Alerts.Upsert(ctx, baseRequestContext(ctx, ""), systemrepo.UpsertAlertInput{
		AlertType:    "STORAGE_WARNING",
		Severity:     systemrepo.AlertSeverityHigh,
		Title:        "Storage warning",
		Message:      fmt.Sprintf("storage operation %s failed for %s %d: %s", strings.TrimSpace(operation), resourceTypeFromCandidate(candidate.MediaType), candidate.MediaID, strings.TrimSpace(err.Error())),
		Source:       sourceService,
		ResourceType: resourceTypeFromCandidate(candidate.MediaType),
		ResourceID:   candidate.MediaID,
	})
}

func resourceTypeFromCandidate(mediaType string) string {
	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case "recording":
		return "recording"
	case "replay":
		return "replay"
	default:
		return strings.ToLower(strings.TrimSpace(mediaType))
	}
}
