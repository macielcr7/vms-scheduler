package scheduler

import (
	"context"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	recordingschedule "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording_schedule"
)

type ScheduleRepository interface {
	ListDue(ctx context.Context, rctx requestcontext.RequestContext, now time.Time, limit uint32) ([]recordingschedule.Schedule, error)
	UpdateRun(ctx context.Context, rctx requestcontext.RequestContext, scheduleID uint64, lastRun *time.Time, nextRun time.Time) error
}
