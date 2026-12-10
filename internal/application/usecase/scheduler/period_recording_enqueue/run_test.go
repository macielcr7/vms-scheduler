package period_recording_enqueue

import (
	"context"
	"errors"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	periodrecordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	recordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording"
	replaysessionentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/replay_session"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

type fakeMedia struct {
	items              []periodrecordingentity.PeriodRecording
	err                error
	updatePeriodCalls  []schedulerrepo.PeriodRecordingUpdateStatusPatch
	lastUpdatedRequest uint64
}

func (f fakeMedia) CreateScheduledRecording(context.Context, requestcontext.RequestContext, schedulerrepo.CreateScheduledRecordingInput) (recordingentity.Recording, error) {
	panic("unexpected call")
}
func (f fakeMedia) UpdateRecordingStatus(context.Context, requestcontext.RequestContext, uint64, string) error {
	panic("unexpected call")
}
func (f fakeMedia) CreateReplaySession(context.Context, requestcontext.RequestContext, uint64, uint64, uint64, time.Time, time.Time, string) (replaysessionentity.ReplaySession, error) {
	panic("unexpected call")
}
func (f fakeMedia) UpdateReplaySessionStatus(context.Context, requestcontext.RequestContext, uint64, string, string) error {
	panic("unexpected call")
}
func (f fakeMedia) ListPendingPeriodRecordings(context.Context, requestcontext.RequestContext, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return append([]periodrecordingentity.PeriodRecording(nil), f.items...), f.err
}
func (f fakeMedia) ListReleasedPeriodRecordings(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	panic("unexpected call")
}
func (f fakeMedia) GetPeriodRecording(context.Context, requestcontext.RequestContext, uint64) (periodrecordingentity.PeriodRecording, error) {
	panic("unexpected call")
}
func (f *fakeMedia) UpdatePeriodRecordingStatus(_ context.Context, _ requestcontext.RequestContext, periodRecordingID uint64, patch schedulerrepo.PeriodRecordingUpdateStatusPatch) (bool, error) {
	f.lastUpdatedRequest = periodRecordingID
	f.updatePeriodCalls = append(f.updatePeriodCalls, patch)
	return true, nil
}
func (f fakeMedia) ListPendingConversion(context.Context, requestcontext.RequestContext, []string, uint32) ([]conversioncandidate.Candidate, error) {
	panic("unexpected call")
}
func (f fakeMedia) MarkConversionQueued(context.Context, requestcontext.RequestContext, conversioncandidate.Candidate) error {
	panic("unexpected call")
}
func (f fakeMedia) ListExpired(context.Context, requestcontext.RequestContext, time.Time, uint32, uint32) ([]cleanupcandidate.Candidate, error) {
	panic("unexpected call")
}
func (f fakeMedia) DeleteMedia(context.Context, requestcontext.RequestContext, string, uint64) error {
	panic("unexpected call")
}

type fakePublisher struct {
	jobs []schedulersvc.PeriodRecordingJob
	err  error
}

func (f *fakePublisher) PublishConversion(context.Context, conversioncandidate.Candidate) error {
	panic("unexpected call")
}

func (f *fakePublisher) PublishDelayedPeriodRecording(_ context.Context, job schedulersvc.PeriodRecordingJob) error {
	f.jobs = append(f.jobs, job)
	return f.err
}

type fakeIdempotency struct{}

func (fakeIdempotency) AcquireIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, string, uint32) (idempotencyrepo.AcquireStatus, map[string]any, error) {
	return idempotencyrepo.AcquireStatusAcquired, nil, nil
}
func (fakeIdempotency) CompleteIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, map[string]any) error {
	return nil
}
func (fakeIdempotency) FailIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, string) error {
	return nil
}
func (fakeIdempotency) ReleaseIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, string) error {
	return nil
}

func TestRunPendingPeriodRecordings_PublishesDelayedJob(t *testing.T) {
	t.Parallel()

	pub := &fakePublisher{}
	now := time.Date(2026, 3, 20, 12, 0, 0, 0, time.UTC)
	media := &fakeMedia{items: []periodrecordingentity.PeriodRecording{{
		ID:        11,
		ReleaseAt: now.Add(4*time.Minute + 59*time.Second),
		Status:    "pending",
	}}}
	uc := RunPendingPeriodRecordings{
		Media:       media,
		Publisher:   pub,
		Idempotency: fakeIdempotency{},
	}

	out, err := uc.Execute(context.Background(), RunInput{Now: now})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if out.Published != 1 || len(pub.jobs) != 1 {
		t.Fatalf("out=%+v jobs=%d", out, len(pub.jobs))
	}
	if pub.jobs[0].PeriodRecordingID != 11 {
		t.Fatalf("job=%+v", pub.jobs[0])
	}
	if len(media.updatePeriodCalls) != 1 || media.updatePeriodCalls[0].Status == nil || *media.updatePeriodCalls[0].Status != "scheduled" {
		t.Fatalf("period updates=%+v", media.updatePeriodCalls)
	}
}

func TestRunPendingPeriodRecordings_PropagatesPublishError(t *testing.T) {
	t.Parallel()

	media := &fakeMedia{items: []periodrecordingentity.PeriodRecording{{
		ID:        11,
		ReleaseAt: time.Date(2026, 3, 20, 12, 4, 59, 0, time.UTC),
		Status:    "pending",
	}}}
	uc := RunPendingPeriodRecordings{
		Media:       media,
		Publisher:   &fakePublisher{err: errors.New("rabbit down")},
		Idempotency: fakeIdempotency{},
	}

	out, err := uc.Execute(context.Background(), RunInput{Now: time.Date(2026, 3, 20, 12, 0, 0, 0, time.UTC)})
	if err == nil {
		t.Fatalf("expected error")
	}
	if out.Failed != 1 {
		t.Fatalf("out=%+v", out)
	}
}
