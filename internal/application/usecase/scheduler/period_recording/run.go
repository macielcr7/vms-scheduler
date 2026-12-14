package period_recording

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

var ErrInvalidInput = errors.New("invalid input")

type RunInput struct{ Now time.Time }
type RunOutput struct {
	Scanned, Started, Skipped, Failed, Processed int
	OldestDueAgeSeconds                          uint64
	BacklogObserved                              bool
}

type RunReleasedPeriodRecordings struct {
	Runs             schedulerrepo.PeriodRunRepository
	Catalog          schedulerrepo.CatalogRepository
	Engine           schedulersvc.Engine
	BatchLimit       uint32
	LeaseSeconds     uint32
	ExecutionTimeout time.Duration
}

// Execute scans the database directly, independent of message delivery.
func (u RunReleasedPeriodRecordings) Execute(ctx context.Context, _ RunInput) (RunOutput, error) {
	if u.Runs == nil || u.Catalog == nil || u.Engine == nil {
		return RunOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}
	limit := schedulersvc.NormalizeBatchLimit(u.BatchLimit)
	due, err := u.Runs.ListDuePeriodRuns(ctx, baseRequestContext(ctx), limit)
	if err != nil {
		return RunOutput{}, err
	}
	output := RunOutput{Scanned: len(due.IDs), OldestDueAgeSeconds: due.OldestDueAgeSeconds, BacklogObserved: true}
	var errs []error
	for _, id := range due.IDs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		item, err := u.executeByID(ctx, id)
		output.Started += item.Started
		output.Skipped += item.Skipped
		output.Failed += item.Failed
		output.Processed += item.Processed
		if err != nil {
			errs = append(errs, fmt.Errorf("period recording %d: %w", id, err))
		}
	}
	return output, errors.Join(errs...)
}

// ExecuteByID processes exactly the request identified by a notification.
func (u RunReleasedPeriodRecordings) ExecuteByID(ctx context.Context, id uint64) error {
	_, err := u.executeByID(ctx, id)
	return err
}

func (u RunReleasedPeriodRecordings) executeByID(ctx context.Context, id uint64) (RunOutput, error) {
	if u.Runs == nil || u.Catalog == nil || u.Engine == nil || id == 0 {
		return RunOutput{Failed: 1}, fmt.Errorf("%w: dependencies and id are required", ErrInvalidInput)
	}
	timeout := u.ExecutionTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	// The per-attempt budget must fit inside the largest supported lease.
	if timeout > 3585*time.Second {
		timeout = 3585 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	owner := uuid.NewString()
	ttl := u.LeaseSeconds
	if ttl == 0 {
		ttl = 120
	}
	if ttl > 3600 {
		ttl = 3600
	}
	minimumTTL := uint32((timeout+time.Second-1)/time.Second) + 15
	if ttl < minimumTTL {
		ttl = minimumTTL
	}
	rctx := baseRequestContext(ctx)
	item, err := u.Runs.ClaimPeriodRun(ctx, rctx, id, owner, ttl)
	if err != nil {
		return RunOutput{Failed: 1}, err
	}
	if !item.Acquired {
		switch item.Status {
		case "completed", "failed", "canceled", "missing", "pending", "scheduled", "processing":
			return RunOutput{Skipped: 1}, nil
		default:
			return RunOutput{Skipped: 1}, fmt.Errorf("period recording %d is not claimable: %w", id, repositorycommon.ErrUnavailable)
		}
	}
	finish := func(failed bool, message string) (RunOutput, error) {
		updated, err := u.Runs.FinishPeriodRun(ctx, rctx, id, owner, item.ReplaySessionID, failed, false, message)
		if err != nil {
			return RunOutput{Failed: 1}, err
		}
		if !updated {
			return RunOutput{Failed: 1}, fmt.Errorf("period recording %d claim expired: %w", id, repositorycommon.ErrUnavailable)
		}
		if failed {
			return RunOutput{Processed: 1, Failed: 1}, nil
		}
		return RunOutput{Processed: 1, Started: 1}, nil
	}
	switch item.ReplayStatus {
	case "downloading", "completed":
		return finish(false, "replay_started")
	case "failed":
		return finish(true, "replay_failed")
	case "pending":
	default:
		return RunOutput{Failed: 1}, fmt.Errorf("unexpected replay status %q: %w", item.ReplayStatus, repositorycommon.ErrUnavailable)
	}
	if !item.ReplayProofSupported {
		return RunOutput{Failed: 1}, fmt.Errorf("database does not support durable engine attempt tracking: %w", repositorycommon.ErrUnavailable)
	}
	markAttempt := func(reason string) error {
		updated, err := u.Runs.FinishPeriodRun(ctx, rctx, id, owner, item.ReplaySessionID, false, true, reason)
		if err != nil {
			return err
		}
		if !updated {
			return fmt.Errorf("period recording %d claim or replay changed: %w", id, repositorycommon.ErrUnavailable)
		}
		return nil
	}
	dvr, err := u.Catalog.GetDvrRuntime(ctx, rctx, item.DvrID)
	if err != nil {
		return RunOutput{Failed: 1}, err
	}
	camera, err := u.Catalog.GetCamera(ctx, rctx, item.CameraID)
	if err != nil {
		return RunOutput{Failed: 1}, err
	}
	channelChanged := item.AutoRecoveryChannel != nil && camera.Channel != *item.AutoRecoveryChannel
	if (camera.DvrID != 0 && camera.DvrID != item.DvrID) || camera.Status != "active" || !camera.RecordingEnabled || channelChanged {
		if item.ReplayProvenUnstarted {
			return finish(true, "camera_not_recordable")
		}
		if err := markAttempt("engine_attempt_uncertain: camera_not_recordable"); err != nil {
			return RunOutput{Failed: 1}, err
		}
		return RunOutput{Failed: 1}, fmt.Errorf("camera unavailable for replay with uncertain engine outcome: %w", repositorycommon.ErrUnavailable)
	}
	// Persist uncertainty before dispatch, so a lost reply or worker cannot
	// make a subsequent claim mistake this replay for a never-sent one.
	if err := markAttempt("engine_attempt_uncertain: dispatching"); err != nil {
		return RunOutput{Failed: 1}, err
	}
	accepted, message, replayID, err := u.Engine.DownloadReplay(ctx, rctx, schedulersvc.DownloadReplayInput{
		Dvr: dvr, CameraID: camera.ID, Channel: camera.Channel, StreamType: camera.StreamType,
		Start: item.StartTime, End: item.EndTime, FilePath: item.ReplayFilePath, ReplaySessionID: item.ReplaySessionID,
	})
	if err != nil {
		// Best effort with the same bounded context; dispatching is already durable.
		_ = markAttempt("engine_attempt_uncertain: engine_response_unknown")
		return RunOutput{Failed: 1}, err
	}
	if !accepted {
		// The Engine rejects capacity before opening the SDK or creating
		// files. Only this explicit response can safely rearm the same ID.
		if item.AutoRecoveryChannel != nil && item.ReplayProvenUnstarted && replayID == item.ReplaySessionID && message == "replay_capacity_reached" {
			if err := markAttempt("engine_rejected_before_start: replay_capacity_reached"); err != nil {
				return RunOutput{Failed: 1}, err
			}
			return RunOutput{Processed: 1, Skipped: 1}, nil
		}
		reason := "engine_attempt_uncertain: engine_rejected"
		if message == "replay_transition_in_progress" || message == "media_finalization_in_progress" {
			reason = "engine_attempt_uncertain: " + message
		}
		_ = markAttempt(reason)
		return RunOutput{Failed: 1}, fmt.Errorf("engine rejected replay: %s: %w", message, repositorycommon.ErrUnavailable)
	}
	if replayID != 0 && replayID != item.ReplaySessionID {
		_ = markAttempt("engine_attempt_uncertain: unexpected_replay_id")
		return RunOutput{Failed: 1}, fmt.Errorf("engine returned unexpected replay id: %w", repositorycommon.ErrUnavailable)
	}
	return finish(false, "replay_started")
}

func baseRequestContext(ctx context.Context) requestcontext.RequestContext {
	return requestcontext.RequestContext{CorrelationID: appshared.CorrelationIDFromContext(ctx), SourceService: "vms-scheduler"}.Normalize()
}
