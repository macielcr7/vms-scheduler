package recording_schedule

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	recordingschedule "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording_schedule"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

const (
	sourceService         = "vms-scheduler"
	idempotencyScopeStart = "scheduler.start_record"
)

var ErrInvalidInput = errors.New("invalid input")

type RunDueInput struct {
	Now time.Time
}

type RunDueOutput struct {
	Scanned     int
	Started     int
	Initialized int
	Skipped     int
	Failed      int
}

type RunDueSchedules struct {
	Schedules             schedulerrepo.ScheduleRepository
	Catalog               schedulerrepo.CatalogRepository
	Media                 schedulerrepo.MediaRepository
	Engine                schedulersvc.Engine
	Idempotency           idempotencyrepo.KeyRepository
	ReleaseRecoveries     *MemoryReleaseRecoveryStore
	Clock                 appshared.Clock
	BatchLimit            uint32
	IdempotencyTTLSeconds uint32
}

func (u RunDueSchedules) Execute(ctx context.Context, input RunDueInput) (RunDueOutput, error) {
	if u.Schedules == nil || u.Catalog == nil || u.Media == nil || u.Engine == nil || u.Idempotency == nil {
		return RunDueOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}

	now := input.Now.UTC()
	if now.IsZero() {
		now = useClock(u.Clock).Now().UTC()
	}

	items, err := u.Schedules.ListDue(ctx, baseRequestContext(ctx, ""), now, normalizeLimit(u.BatchLimit))
	if err != nil {
		return RunDueOutput{}, err
	}

	output := RunDueOutput{Scanned: len(items)}
	var itemErrors []error

	for _, schedule := range items {
		itemOutput, itemErr := u.handleSchedule(ctx, schedule.Normalize(), now)
		output.Started += itemOutput.Started
		output.Initialized += itemOutput.Initialized
		output.Skipped += itemOutput.Skipped
		output.Failed += itemOutput.Failed
		if itemErr != nil {
			itemErrors = append(itemErrors, fmt.Errorf("schedule %d: %w", schedule.ID, itemErr))
		}
	}

	return output, errors.Join(itemErrors...)
}

func (u RunDueSchedules) handleSchedule(ctx context.Context, schedule recordingschedule.Schedule, now time.Time) (RunDueOutput, error) {
	occurrence, err := schedulersvc.CalculateOccurrence(schedule, now)
	if err != nil {
		return RunDueOutput{Failed: 1}, err
	}

	if occurrence.InitializeOnly {
		if err := u.Schedules.UpdateRun(ctx, baseRequestContext(ctx, ""), schedule.ID, nil, occurrence.NextRun); err != nil {
			return RunDueOutput{Failed: 1}, err
		}
		return RunDueOutput{Initialized: 1}, nil
	}

	if !occurrence.Due {
		return RunDueOutput{Skipped: 1}, nil
	}

	idempotencyKey := buildScheduleKey(schedule.ID, occurrence.ScheduledStart)
	if err := u.retryPendingRelease(ctx, idempotencyKey); err != nil {
		return RunDueOutput{Failed: 1}, err
	}
	rctx := baseRequestContext(ctx, idempotencyKey)
	status, _, err := u.Idempotency.AcquireIdempotencyKey(
		ctx,
		rctx,
		idempotencyScopeStart,
		idempotencyKey,
		hashScheduleRequest(schedule, occurrence),
		normalizeTTL(u.IdempotencyTTLSeconds),
	)
	if err != nil {
		return RunDueOutput{Failed: 1}, err
	}

	switch status {
	case idempotencyrepo.AcquireStatusAcquired:
		if occurrence.Policy == schedulersvc.OccurrencePolicyMissed {
			return u.finalizeTerminalOutcome(ctx, rctx, schedule, occurrence, RunDueOutput{Skipped: 1}, map[string]any{
				"status": "skipped",
				"reason": "occurrence_missed",
			})
		}
		return u.handleAcquired(ctx, rctx, schedule, occurrence)
	case idempotencyrepo.AcquireStatusAlreadyCompleted:
		u.forgetPendingRelease(idempotencyKey)
		if err := u.Schedules.UpdateRun(ctx, baseRequestContext(ctx, ""), schedule.ID, timePtr(occurrence.ScheduledStart), occurrence.NextRun); err != nil {
			return RunDueOutput{Failed: 1}, err
		}
		return RunDueOutput{Skipped: 1}, nil
	case idempotencyrepo.AcquireStatusAlreadyInProgress:
		return RunDueOutput{Skipped: 1}, nil
	default:
		return RunDueOutput{Failed: 1}, fmt.Errorf("unexpected acquire status: %d", status)
	}
}

func (u RunDueSchedules) handleAcquired(ctx context.Context, rctx requestcontext.RequestContext, schedule recordingschedule.Schedule, occurrence schedulersvc.Occurrence) (RunDueOutput, error) {
	dvr, err := u.Catalog.GetDvrRuntime(ctx, rctx, schedule.DvrID)
	if err != nil {
		return u.releaseRetryableFailure(ctx, rctx, "load_dvr_runtime_failed", err)
	}
	camera, err := u.Catalog.GetCamera(ctx, rctx, schedule.CameraID)
	if err != nil {
		return u.releaseRetryableFailure(ctx, rctx, "load_camera_failed", err)
	}

	if camera.Status != "active" || !camera.RecordingEnabled {
		return u.finalizeTerminalOutcome(ctx, rctx, schedule, occurrence, RunDueOutput{Skipped: 1}, map[string]any{
			"status": "skipped",
			"reason": "camera_not_recordable",
			"camera": camera.ID,
		})
	}

	durationSeconds := uint32(occurrence.Duration / time.Second)
	if durationSeconds == 0 {
		return u.finalizeTerminalOutcome(ctx, rctx, schedule, occurrence, RunDueOutput{Skipped: 1}, map[string]any{
			"status": "skipped",
			"reason": "remaining_window_too_short",
		})
	}

	recording, err := u.Media.CreateScheduledRecording(ctx, rctx, schedulerrepo.CreateScheduledRecordingInput{
		DvrID:           schedule.DvrID,
		CameraID:        schedule.CameraID,
		UserID:          schedule.UserID,
		ScheduleID:      schedule.ID,
		RetentionDays:   schedule.RetentionDays,
		StartTime:       occurrence.EffectiveStart,
		EndTime:         occurrence.EffectiveEnd,
		DurationSeconds: durationSeconds,
	})
	if err != nil {
		return u.releaseRetryableFailure(ctx, rctx, "create_recording_failed", err)
	}

	accepted, message, _, err := u.Engine.StartRecord(ctx, rctx, schedulersvc.StartRecordInput{
		Dvr:             dvr,
		CameraID:        camera.ID,
		Channel:         camera.Channel,
		StreamType:      camera.StreamType,
		DurationSeconds: durationSeconds,
		FilePath:        recording.FilePath,
		RecordingID:     recording.ID,
	})
	if err != nil || !accepted {
		_ = u.Media.UpdateRecordingStatus(appshared.DetachContext(ctx), baseRequestContext(ctx, ""), recording.ID, "failed")
		failErr := err
		if failErr == nil {
			failErr = fmt.Errorf("engine rejected start_record: %s", message)
		}
		return u.releaseRetryableFailure(ctx, rctx, "start_record_failed", failErr)
	}

	_ = u.Media.UpdateRecordingStatus(appshared.DetachContext(ctx), baseRequestContext(ctx, ""), recording.ID, "processing")

	return u.finalizeTerminalOutcome(ctx, rctx, schedule, occurrence, RunDueOutput{Started: 1}, map[string]any{
		"status":       "started",
		"recording_id": recording.ID,
	})
}

func (u RunDueSchedules) releaseRetryableFailure(ctx context.Context, rctx requestcontext.RequestContext, reason string, err error) (RunDueOutput, error) {
	failMessage := reason
	if err != nil {
		failMessage = fmt.Sprintf("%s: %v", reason, err)
	}
	if failErr := u.Idempotency.ReleaseIdempotencyKey(ctx, rctx, idempotencyScopeStart, rctx.IdempotencyKey, failMessage); failErr != nil {
		if !errors.Is(failErr, repositorycommon.ErrNotFound) {
			u.rememberPendingRelease(rctx, failMessage)
		}
		return RunDueOutput{Failed: 1}, errors.Join(err, failErr)
	}
	u.forgetPendingRelease(rctx.IdempotencyKey)
	return RunDueOutput{Failed: 1}, err
}

func (u RunDueSchedules) finalizeTerminalOutcome(ctx context.Context, rctx requestcontext.RequestContext, schedule recordingschedule.Schedule, occurrence schedulersvc.Occurrence, output RunDueOutput, response map[string]any) (RunDueOutput, error) {
	u.forgetPendingRelease(rctx.IdempotencyKey)
	payload := map[string]any{
		"schedule_id":     schedule.ID,
		"policy":          string(occurrence.Policy),
		"scheduled_start": occurrence.ScheduledStart.UTC().Format(time.RFC3339),
		"scheduled_end":   occurrence.ScheduledEnd.UTC().Format(time.RFC3339),
	}
	if !occurrence.EffectiveStart.IsZero() {
		payload["effective_start"] = occurrence.EffectiveStart.UTC().Format(time.RFC3339Nano)
	}
	if !occurrence.EffectiveEnd.IsZero() {
		payload["effective_end"] = occurrence.EffectiveEnd.UTC().Format(time.RFC3339Nano)
	}
	for key, value := range response {
		payload[key] = value
	}

	var errs []error
	if err := u.Idempotency.CompleteIdempotencyKey(ctx, rctx, idempotencyScopeStart, rctx.IdempotencyKey, payload); err != nil {
		errs = append(errs, err)
	}
	if err := u.Schedules.UpdateRun(ctx, baseRequestContext(ctx, ""), schedule.ID, timePtr(occurrence.ScheduledStart), occurrence.NextRun); err != nil {
		errs = append(errs, err)
	}
	return output, errors.Join(errs...)
}

func (u RunDueSchedules) retryPendingRelease(ctx context.Context, idempotencyKey string) error {
	if u.ReleaseRecoveries == nil {
		return nil
	}

	recovery, ok := u.ReleaseRecoveries.Load(idempotencyScopeStart, idempotencyKey)
	if !ok {
		return nil
	}

	rctx := requestcontext.RequestContext{
		IdempotencyKey: idempotencyKey,
		SourceService:  sourceService,
	}
	if recovery.OwnerToken != "" {
		rctx.CorrelationID = appshared.CorrelationIDFromContext(ctx)
		rctx.RequestID = recovery.OwnerToken
	}

	if err := u.Idempotency.ReleaseIdempotencyKey(ctx, rctx, idempotencyScopeStart, idempotencyKey, recovery.ErrorMessage); err != nil {
		if errors.Is(err, repositorycommon.ErrNotFound) {
			u.forgetPendingRelease(idempotencyKey)
			return nil
		}
		return fmt.Errorf("recover pending idempotency release %s: %w", idempotencyKey, err)
	}

	u.forgetPendingRelease(idempotencyKey)
	return nil
}

func baseRequestContext(ctx context.Context, idempotencyKey string) requestcontext.RequestContext {
	return requestcontext.RequestContext{
		CorrelationID:  appshared.CorrelationIDFromContext(ctx),
		IdempotencyKey: idempotencyKey,
		SourceService:  sourceService,
	}
}

func buildScheduleKey(scheduleID uint64, start time.Time) string {
	return fmt.Sprintf("schedule:%d:%s", scheduleID, start.UTC().Format(time.RFC3339))
}

func hashScheduleRequest(schedule recordingschedule.Schedule, occurrence schedulersvc.Occurrence) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d|%d|%d|%d|%s|%s|%s|%s",
		schedule.ID,
		schedule.DvrID,
		schedule.CameraID,
		schedule.UserID,
		occurrence.ScheduledStart.UTC().Format(time.RFC3339),
		occurrence.ScheduledEnd.UTC().Format(time.RFC3339),
		schedule.StartTime,
		schedule.EndTime,
	)))
	return hex.EncodeToString(sum[:])
}

func normalizeTTL(ttl uint32) uint32 {
	if ttl == 0 {
		return 120
	}
	return ttl
}

func normalizeLimit(limit uint32) uint32 {
	if limit == 0 {
		return 100
	}
	return limit
}

func timePtr(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	return &value
}

func useClock(clock appshared.Clock) appshared.Clock {
	if clock == nil {
		return appshared.SystemClock{}
	}
	return clock
}

func (u RunDueSchedules) rememberPendingRelease(rctx requestcontext.RequestContext, errorMessage string) {
	if u.ReleaseRecoveries == nil || rctx.IdempotencyKey == "" {
		return
	}
	u.ReleaseRecoveries.Remember(
		idempotencyScopeStart,
		rctx.IdempotencyKey,
		ownerToken(rctx),
		errorMessage,
	)
}

func (u RunDueSchedules) forgetPendingRelease(idempotencyKey string) {
	if u.ReleaseRecoveries == nil || idempotencyKey == "" {
		return
	}
	u.ReleaseRecoveries.Forget(idempotencyScopeStart, idempotencyKey)
}

func ownerToken(rctx requestcontext.RequestContext) string {
	if rctx.RequestID != "" {
		return rctx.RequestID
	}
	return rctx.CorrelationID
}
