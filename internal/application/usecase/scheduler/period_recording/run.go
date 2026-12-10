package period_recording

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
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

const (
	sourceService             = "vms-scheduler"
	idempotencyScopeProcess   = "scheduler.period_recording"
	defaultSuccessStatus      = "replay_started"
	defaultUnavailableMessage = "dependency_unavailable"
)

var ErrInvalidInput = errors.New("invalid input")

type RunInput struct {
	Now time.Time
}

type RunOutput struct {
	Scanned   int
	Started   int
	Skipped   int
	Failed    int
	Processed int
}

type RunReleasedPeriodRecordings struct {
	Catalog               schedulerrepo.CatalogRepository
	Media                 schedulerrepo.MediaRepository
	Engine                schedulersvc.Engine
	Idempotency           idempotencyrepo.KeyRepository
	Clock                 appshared.Clock
	BatchLimit            uint32
	IdempotencyTTLSeconds uint32
}

func (u RunReleasedPeriodRecordings) Execute(ctx context.Context, input RunInput) (RunOutput, error) {
	if u.Catalog == nil || u.Media == nil || u.Engine == nil || u.Idempotency == nil {
		return RunOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}

	now := input.Now.UTC()
	if now.IsZero() {
		now = useClock(u.Clock).Now().UTC()
	}

	rctx := baseRequestContext(ctx, "")
	items, err := u.Media.ListReleasedPeriodRecordings(ctx, rctx, now, normalizeLimit(u.BatchLimit))
	if err != nil {
		return RunOutput{}, err
	}

	output := RunOutput{Scanned: len(items)}
	var itemErrors []error

	for _, item := range items {
		item = item.Normalize()
		itemOutput, itemErr := u.handleItem(ctx, item)
		output.Started += itemOutput.Started
		output.Skipped += itemOutput.Skipped
		output.Failed += itemOutput.Failed
		output.Processed += itemOutput.Processed
		if itemErr != nil {
			itemErrors = append(itemErrors, fmt.Errorf("period recording %d: %w", item.ID, itemErr))
		}
	}

	return output, errors.Join(itemErrors...)
}

func (u RunReleasedPeriodRecordings) handleItem(ctx context.Context, item periodrecordingentity.PeriodRecording) (RunOutput, error) {
	idempotencyKey := buildProcessKey(item.ID)
	rctx := baseRequestContext(ctx, idempotencyKey)

	status, _, err := u.Idempotency.AcquireIdempotencyKey(
		ctx,
		rctx,
		idempotencyScopeProcess,
		idempotencyKey,
		hashPeriodRecording(item),
		normalizeTTL(u.IdempotencyTTLSeconds),
	)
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

	return u.processAcquired(ctx, rctx, item)
}

func (u RunReleasedPeriodRecordings) processAcquired(ctx context.Context, rctx requestcontext.RequestContext, item periodrecordingentity.PeriodRecording) (RunOutput, error) {
	processing := "processing"
	starting := "starting_replay"
	if _, err := u.Media.UpdatePeriodRecordingStatus(ctx, rctx, item.ID, schedulerrepo.PeriodRecordingUpdateStatusPatch{
		Status:        &processing,
		StatusMessage: &starting,
	}); err != nil {
		return u.releaseRetryableFailure(ctx, rctx, err)
	}

	dvr, err := u.Catalog.GetDvrRuntime(ctx, rctx, item.DvrID)
	if err != nil {
		return u.failTerminal(ctx, rctx, item, defaultUnavailableMessage, err, 0)
	}
	camera, err := u.Catalog.GetCamera(ctx, rctx, item.CameraID)
	if err != nil {
		return u.failTerminal(ctx, rctx, item, defaultUnavailableMessage, err, 0)
	}
	if camera.DvrID != 0 && camera.DvrID != item.DvrID {
		return u.failTerminal(ctx, rctx, item, "camera_not_in_dvr", nil, 0)
	}
	if camera.Status != "active" || !camera.RecordingEnabled {
		return u.failTerminal(ctx, rctx, item, "camera_not_recordable", nil, 0)
	}

	replay, err := u.Media.CreateReplaySession(ctx, rctx, item.DvrID, item.CameraID, item.UserID, item.StartTime, item.EndTime, "")
	if err != nil {
		return u.failTerminal(ctx, rctx, item, "create_replay_session_failed", err, 0)
	}
	if _, err := u.Media.UpdatePeriodRecordingStatus(ctx, rctx, item.ID, schedulerrepo.PeriodRecordingUpdateStatusPatch{
		Status:          &processing,
		StatusMessage:   &starting,
		ReplaySessionID: uint64Ptr(replay.ID),
	}); err != nil {
		return u.failTerminal(ctx, rctx, item, "update_period_recording_failed", err, replay.ID)
	}

	accepted, message, _, err := u.Engine.DownloadReplay(ctx, rctx, schedulersvc.DownloadReplayInput{
		Dvr:             dvr,
		CameraID:        camera.ID,
		Channel:         camera.Channel,
		StreamType:      camera.StreamType,
		Start:           item.StartTime,
		End:             item.EndTime,
		FilePath:        replay.FilePath,
		ReplaySessionID: replay.ID,
	})
	if err != nil || !accepted {
		failErr := err
		if failErr == nil {
			failErr = fmt.Errorf("engine rejected download_replay: %s", message)
		}
		return u.failTerminal(ctx, rctx, item, "download_replay_failed", failErr, replay.ID)
	}

	if err := u.Media.UpdateReplaySessionStatus(appshared.DetachContext(ctx), baseRequestContext(ctx, ""), replay.ID, "downloading", ""); err != nil {
		return u.failTerminal(ctx, rctx, item, "update_replay_session_failed", err, replay.ID)
	}

	completed := "completed"
	if _, err := u.Media.UpdatePeriodRecordingStatus(ctx, rctx, item.ID, schedulerrepo.PeriodRecordingUpdateStatusPatch{
		Status:          &completed,
		StatusMessage:   stringPtr(defaultSuccessStatus),
		ReplaySessionID: uint64Ptr(replay.ID),
	}); err != nil {
		return u.failTerminal(ctx, rctx, item, "update_period_recording_failed", err, replay.ID)
	}

	if err := u.Idempotency.CompleteIdempotencyKey(ctx, rctx, idempotencyScopeProcess, rctx.IdempotencyKey, map[string]any{
		"period_recording_id": item.ID,
		"replay_session_id":   replay.ID,
		"status":              completed,
	}); err != nil {
		return RunOutput{Failed: 1}, err
	}

	return RunOutput{Processed: 1, Started: 1}, nil
}

func (u RunReleasedPeriodRecordings) failTerminal(ctx context.Context, rctx requestcontext.RequestContext, item periodrecordingentity.PeriodRecording, reason string, err error, replaySessionID uint64) (RunOutput, error) {
	message := reason
	if err != nil {
		message = fmt.Sprintf("%s: %v", reason, err)
	}

	if replaySessionID != 0 {
		_ = u.Media.UpdateReplaySessionStatus(appshared.DetachContext(ctx), baseRequestContext(ctx, ""), replaySessionID, "failed", message)
	}

	failed := "failed"
	_, updateErr := u.Media.UpdatePeriodRecordingStatus(appshared.DetachContext(ctx), baseRequestContext(ctx, ""), item.ID, schedulerrepo.PeriodRecordingUpdateStatusPatch{
		Status:          &failed,
		StatusMessage:   &message,
		ReplaySessionID: optionalReplaySessionID(replaySessionID),
	})
	completeErr := u.Idempotency.CompleteIdempotencyKey(ctx, rctx, idempotencyScopeProcess, rctx.IdempotencyKey, map[string]any{
		"period_recording_id": item.ID,
		"status":              failed,
		"message":             message,
	})

	return RunOutput{Processed: 1, Failed: 1}, errors.Join(err, updateErr, completeErr)
}

func (u RunReleasedPeriodRecordings) releaseRetryableFailure(ctx context.Context, rctx requestcontext.RequestContext, err error) (RunOutput, error) {
	releaseErr := u.Idempotency.ReleaseIdempotencyKey(ctx, rctx, idempotencyScopeProcess, rctx.IdempotencyKey, err.Error())
	if releaseErr != nil && !errors.Is(releaseErr, repositorycommon.ErrNotFound) {
		return RunOutput{Failed: 1}, errors.Join(err, releaseErr)
	}
	return RunOutput{Failed: 1}, err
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

func buildProcessKey(id uint64) string {
	return fmt.Sprintf("period-recording:%d", id)
}

func hashPeriodRecording(item periodrecordingentity.PeriodRecording) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%d:%d:%s:%s:%s",
		item.ID,
		item.DvrID,
		item.CameraID,
		item.StartTime.UTC().Format(time.RFC3339Nano),
		item.EndTime.UTC().Format(time.RFC3339Nano),
		item.ReleaseAt.UTC().Format(time.RFC3339Nano),
	)))
	return hex.EncodeToString(sum[:])
}

func stringPtr(v string) *string {
	return &v
}

func uint64Ptr(v uint64) *uint64 {
	return &v
}

func optionalReplaySessionID(v uint64) *uint64 {
	if v == 0 {
		return nil
	}
	return &v
}
