package scheduler

import (
	"context"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	recordingschedule "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording_schedule"
)

type scheduleRepositoryStub struct{}

func (scheduleRepositoryStub) ListDue(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]recordingschedule.Schedule, error) {
	return []recordingschedule.Schedule{{ID: 7, CameraID: 9}}, nil
}

func (scheduleRepositoryStub) UpdateRun(context.Context, requestcontext.RequestContext, uint64, *time.Time, time.Time) error {
	return nil
}

func TestScheduleRepositoryInterfaceContract(t *testing.T) {
	t.Parallel()

	var repo ScheduleRepository = scheduleRepositoryStub{}
	items, err := repo.ListDue(context.Background(), requestcontext.RequestContext{}, time.Now().UTC(), 20)
	if err != nil {
		t.Fatalf("ListDue error: %v", err)
	}
	if len(items) != 1 || items[0].ID != 7 {
		t.Fatalf("items=%+v", items)
	}
}
