// Package recording_schedule starts durable scheduled recording occurrences.
package recording_schedule

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	recordingschedule "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording_schedule"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

const sourceService = "vms-scheduler"

// ErrInvalidInput describes a misconfigured schedule scan.
var ErrInvalidInput = errors.New("invalid input")

// RunDueInput allows a caller to supply the cutoff for listing due schedules.
type RunDueInput struct {
	Now time.Time
}

// RunDueOutput summarizes the result of a schedule scan.
type RunDueOutput struct {
	Scanned     int
	Started     int
	Initialized int
	Skipped     int
	Failed      int
}

// RunDueSchedules scans the database and acts on the current recording occurrences.
type RunDueSchedules struct {
	Schedules   schedulerrepo.ScheduleRepository
	Catalog     schedulerrepo.CatalogRepository
	Engine      schedulersvc.Engine
	Runs        schedulerrepo.ScheduleRunRepository
	Clock       appshared.Clock
	BatchLimit  uint32
	ItemTimeout time.Duration
}

// Execute scans due schedules and processes each occurrence independently.
func (u RunDueSchedules) Execute(ctx context.Context, input RunDueInput) (RunDueOutput, error) {
	if u.Schedules == nil || u.Catalog == nil || u.Engine == nil || u.Runs == nil {
		return RunDueOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}

	now := input.Now.UTC()
	if now.IsZero() {
		clock := u.Clock
		if clock == nil {
			clock = appshared.SystemClock{}
		}
		now = clock.Now().UTC()
	}
	limit := schedulersvc.NormalizeBatchLimit(u.BatchLimit)
	scanStarted := time.Now()
	items, err := u.Schedules.ListDue(ctx, requestContext(ctx, ""), now, limit)
	if err != nil {
		return RunDueOutput{}, err
	}

	output := RunDueOutput{Scanned: len(items)}
	itemTimeout := u.ItemTimeout
	if itemTimeout <= 0 {
		itemTimeout = 10 * time.Second
	}
	var itemErrors []error
	for _, schedule := range items {
		if err := ctx.Err(); err != nil {
			itemErrors = append(itemErrors, err)
			break
		}
		itemCtx, cancel := context.WithTimeout(ctx, itemTimeout)
		item, err := u.handleSchedule(itemCtx, schedule.Normalize(), now.Add(time.Since(scanStarted)))
		cancel()
		output.Started += item.Started
		output.Initialized += item.Initialized
		output.Skipped += item.Skipped
		output.Failed += item.Failed
		if err != nil {
			itemErrors = append(itemErrors, fmt.Errorf("schedule %d: %w", schedule.ID, err))
		}
	}
	return output, errors.Join(itemErrors...)
}

func (u RunDueSchedules) handleSchedule(ctx context.Context, schedule recordingschedule.Schedule, now time.Time) (RunDueOutput, error) {
	if schedule.NextRunTime.IsZero() {
		occurrence, err := schedulersvc.CalculateOccurrence(schedule, now)
		if err != nil {
			return RunDueOutput{Failed: 1}, err
		}
		initialized, err := u.Runs.InitializeCursor(ctx, requestContext(ctx, ""), schedule.ID, occurrence.ScheduledStart)
		if err != nil {
			return RunDueOutput{Failed: 1}, err
		}
		if !initialized {
			return RunDueOutput{Skipped: 1}, nil
		}
		return RunDueOutput{Initialized: 1}, nil
	}
	if schedule.NextRunTime.After(now) {
		return RunDueOutput{Skipped: 1}, nil
	}

	ref := schedulerrepo.ScheduleRunRef{
		ScheduleID:     schedule.ID,
		ScheduledStart: schedule.NextRunTime.UTC(),
		AttemptToken:   uuid.NewString(),
	}
	rctx := requestContext(ctx, ref.AttemptToken)
	claim, err := u.Runs.Claim(ctx, rctx, ref)
	if err != nil {
		return RunDueOutput{Failed: 1}, err
	}
	switch claim.Status {
	case schedulerrepo.ScheduleRunBusy, schedulerrepo.ScheduleRunStale:
		return RunDueOutput{Skipped: 1}, nil
	case schedulerrepo.ScheduleRunAcquired:
	default:
		return RunDueOutput{Failed: 1}, fmt.Errorf("unexpected schedule run claim %q", claim.Status)
	}

	schedule.StartTime = claim.StartTime
	schedule.EndTime = claim.EndTime
	schedule.DaysOfWeek = claim.DaysOfWeek
	return u.handleClaim(ctx, rctx, ref, schedule, claim)
}

func (u RunDueSchedules) handleClaim(ctx context.Context, rctx requestcontext.RequestContext, ref schedulerrepo.ScheduleRunRef, schedule recordingschedule.Schedule, claim schedulerrepo.ScheduleRunClaim) (RunDueOutput, error) {
	if claim.Outcome != "" {
		return u.finish(ctx, rctx, ref, schedule, claim.DatabaseTime, claim.Outcome, "recovered_outcome", false)
	}
	if !claim.DatabaseTime.Before(claim.ScheduledEnd) {
		// Consult the durable recording before resolving an expired occurrence.
		prepared, err := u.Runs.Prepare(ctx, rctx, ref, schedule.RetentionDays)
		if err != nil {
			return runError(err)
		}
		outcome := prepared.Outcome
		if outcome == "" {
			outcome = schedulerrepo.ScheduleRunSkipped
		}
		return u.finish(ctx, rctx, ref, schedule, prepared.DatabaseTime, outcome, "occurrence_missed", false)
	}

	dvr, err := u.Catalog.GetDvrRuntime(ctx, rctx, claim.DvrID)
	if err != nil {
		return u.release(ctx, rctx, ref, err)
	}
	camera, err := u.Catalog.GetCamera(ctx, rctx, claim.CameraID)
	if err != nil {
		return u.release(ctx, rctx, ref, err)
	}
	if (camera.DvrID != 0 && camera.DvrID != claim.DvrID) || camera.Status != "active" || !camera.RecordingEnabled {
		return u.finish(ctx, rctx, ref, schedule, claim.DatabaseTime, schedulerrepo.ScheduleRunSkipped, "camera_not_recordable", false)
	}

	prepareStarted := time.Now()
	prepared, err := u.Runs.Prepare(ctx, rctx, ref, schedule.RetentionDays)
	if err != nil {
		return runError(err)
	}
	if prepared.Outcome != "" {
		return u.finish(ctx, rctx, ref, schedule, prepared.DatabaseTime, prepared.Outcome, "recording_resolved", false)
	}
	if prepared.RecordingID == 0 || prepared.FilePath == "" || prepared.DurationSeconds == 0 {
		return RunDueOutput{Failed: 1}, errors.New("schedule run preparation did not return a recording")
	}

	windowDeadline := prepareStarted.Add(claim.ScheduledEnd.Sub(prepared.DatabaseTime))
	leaseDeadline := prepareStarted.Add(prepared.LeaseExpiresAt.Sub(prepared.DatabaseTime))
	windowRemaining := time.Until(windowDeadline)
	if windowRemaining < time.Second {
		return u.finish(ctx, rctx, ref, schedule, prepared.DatabaseTime.Add(time.Since(prepareStarted)), schedulerrepo.ScheduleRunSkipped, "occurrence_missed", false)
	}
	deadline := windowDeadline
	if leaseDeadline.Before(deadline) {
		deadline = leaseDeadline
	}
	startCtx, cancel := context.WithDeadline(ctx, deadline)
	if err := startCtx.Err(); err != nil {
		cancel()
		return RunDueOutput{Failed: 1}, err
	}
	accepted, message, recordingID, err := u.Engine.StartRecord(startCtx, rctx, schedulersvc.StartRecordInput{
		Dvr:             dvr,
		CameraID:        camera.ID,
		Channel:         camera.Channel,
		StreamType:      camera.StreamType,
		DurationSeconds: min(prepared.DurationSeconds, uint32(windowRemaining/time.Second)),
		ScheduledEnd:    claim.ScheduledEnd,
		FilePath:        prepared.FilePath,
		RecordingID:     prepared.RecordingID,
	})
	cancel()
	if err != nil {
		// A transport error can hide an acceptance. Keep the recording and let
		// the short reservation expire before another attempt sends the same ID.
		return RunDueOutput{Failed: 1}, err
	}
	if !accepted {
		rejection := fmt.Errorf("engine rejected start_record: %s", message)
		switch message {
		case "recording_transition_in_progress", "media_finalization_in_progress", "media_finalization_path_in_use":
			return RunDueOutput{Failed: 1}, rejection
		default:
			return u.release(ctx, rctx, ref, rejection)
		}
	}
	if recordingID != prepared.RecordingID {
		return RunDueOutput{Failed: 1}, fmt.Errorf("engine acknowledged recording %d, expected %d", recordingID, prepared.RecordingID)
	}
	return u.finish(ctx, rctx, ref, schedule, prepared.DatabaseTime, schedulerrepo.ScheduleRunStarted, "", true)
}

func (u RunDueSchedules) finish(ctx context.Context, rctx requestcontext.RequestContext, ref schedulerrepo.ScheduleRunRef, schedule recordingschedule.Schedule, now time.Time, outcome schedulerrepo.ScheduleRunOutcome, reason string, started bool) (RunDueOutput, error) {
	next, err := schedulersvc.NextUnexpiredOccurrence(schedule, ref.ScheduledStart, now)
	if err != nil {
		return RunDueOutput{Failed: 1}, err
	}
	err = u.Runs.Finish(ctx, rctx, schedulerrepo.FinishScheduleRun{Ref: ref, Outcome: outcome, Reason: reason, NextRun: next})
	if err != nil {
		return runError(err)
	}
	if started {
		return RunDueOutput{Started: 1}, nil
	}
	return RunDueOutput{Skipped: 1}, nil
}

func (u RunDueSchedules) release(ctx context.Context, rctx requestcontext.RequestContext, ref schedulerrepo.ScheduleRunRef, cause error) (RunDueOutput, error) {
	err := u.Runs.Release(ctx, rctx, ref)
	if errors.Is(err, repositorycommon.ErrConflict) {
		err = nil
	}
	return RunDueOutput{Failed: 1}, errors.Join(cause, err)
}

func runError(err error) (RunDueOutput, error) {
	if errors.Is(err, repositorycommon.ErrConflict) {
		return RunDueOutput{Skipped: 1}, nil
	}
	return RunDueOutput{Failed: 1}, err
}

func requestContext(ctx context.Context, attemptToken string) requestcontext.RequestContext {
	return requestcontext.RequestContext{
		CorrelationID: appshared.CorrelationIDFromContext(ctx),
		RequestID:     attemptToken,
		SourceService: sourceService,
	}
}
