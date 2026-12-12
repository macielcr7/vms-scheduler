package period_recording_enqueue

import (
	"context"
	"errors"
	"fmt"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

var ErrInvalidInput = errors.New("invalid input")

type RunInput struct{ Now time.Time }
type RunOutput struct{ Scanned, Published, Skipped, Failed int }

type RunPendingPeriodRecordings struct {
	Media       schedulerrepo.MediaRepository
	Runs        schedulerrepo.PeriodRunRepository
	Publisher   schedulersvc.Publisher
	BatchLimit  uint32
	ItemTimeout time.Duration
}

func (u RunPendingPeriodRecordings) Execute(ctx context.Context, _ RunInput) (RunOutput, error) {
	if u.Media == nil || u.Runs == nil || u.Publisher == nil {
		return RunOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}
	rctx := requestcontext.RequestContext{CorrelationID: appshared.CorrelationIDFromContext(ctx), SourceService: "vms-scheduler"}.Normalize()
	limit := schedulersvc.NormalizeBatchLimit(u.BatchLimit)
	items, err := u.Media.ListPendingPeriodRecordings(ctx, rctx, limit)
	if err != nil {
		return RunOutput{}, err
	}
	out := RunOutput{Scanned: len(items)}
	itemTimeout := u.ItemTimeout
	if itemTimeout <= 0 {
		itemTimeout = 10 * time.Second
	}
	var errs []error
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		item = item.Normalize()
		if item.ID == 0 || item.Status != "pending" {
			out.Skipped++
			continue
		}
		// Persist before notifying. Lost notifications are recovered by the due scanner.
		itemCtx, cancel := context.WithTimeout(ctx, itemTimeout)
		scheduled, err := u.Runs.SchedulePeriodRun(itemCtx, rctx, item.ID)
		if err != nil {
			cancel()
			out.Failed++
			errs = append(errs, fmt.Errorf("schedule period recording %d: %w", item.ID, err))
			continue
		}
		if !scheduled {
			cancel()
			out.Skipped++
			continue
		}
		err = u.Publisher.PublishDelayedPeriodRecording(itemCtx, schedulersvc.PeriodRecordingJob{PeriodRecordingID: item.ID, ReleaseAt: item.ReleaseAt, CorrelationID: rctx.CorrelationID})
		cancel()
		if err != nil {
			out.Failed++
			errs = append(errs, fmt.Errorf("publish period recording %d: %w", item.ID, err))
			continue
		}
		out.Published++
	}
	return out, errors.Join(errs...)
}
