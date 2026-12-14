package scheduler

import (
	"context"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	periodrecording "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
)

type PeriodRun struct {
	periodrecording.PeriodRecording
	Acquired              bool
	ReplayProofSupported  bool
	ReplayProvenUnstarted bool
	ReplayFilePath        string
	ReplayStatus          string
	AutoRecoveryChannel   *uint32
}

type DuePeriodRuns struct {
	IDs                 []uint64
	OldestDueAgeSeconds uint64
}

type PeriodRunRepository interface {
	ListDuePeriodRuns(context.Context, requestcontext.RequestContext, uint32) (DuePeriodRuns, error)
	SchedulePeriodRun(context.Context, requestcontext.RequestContext, uint64) (bool, error)
	ClaimPeriodRun(context.Context, requestcontext.RequestContext, uint64, string, uint32) (PeriodRun, error)
	FinishPeriodRun(context.Context, requestcontext.RequestContext, uint64, string, uint64, bool, bool, string) (bool, error)
}
