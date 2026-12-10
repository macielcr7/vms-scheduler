package period_recording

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
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

type fakeCatalog struct {
	dvr    runtimeentity.Dvr
	camera runtimeentity.Camera
	err    error
}

func (f fakeCatalog) ListActiveDvrs(context.Context, requestcontext.RequestContext) ([]runtimeentity.Dvr, error) {
	return nil, nil
}

func (f fakeCatalog) ListCamerasByDvr(context.Context, requestcontext.RequestContext, uint64) ([]runtimeentity.Camera, error) {
	return nil, nil
}

func (f fakeCatalog) GetDvrRuntime(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Dvr, error) {
	return f.dvr, f.err
}

func (f fakeCatalog) GetCamera(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Camera, error) {
	return f.camera, f.err
}

type fakeMedia struct {
	items                []periodrecordingentity.PeriodRecording
	replay               replaysessionentity.ReplaySession
	listErr              error
	createReplayErr      error
	updatePeriodErr      error
	updateReplayErr      error
	updatePeriodCalls    []schedulerrepo.PeriodRecordingUpdateStatusPatch
	updateReplayCalls    []string
	lastUpdatedRecording uint64
	lastUpdatedReplay    uint64
}

func (f *fakeMedia) CreateScheduledRecording(context.Context, requestcontext.RequestContext, schedulerrepo.CreateScheduledRecordingInput) (recordingentity.Recording, error) {
	panic("unexpected call")
}

func (f *fakeMedia) UpdateRecordingStatus(context.Context, requestcontext.RequestContext, uint64, string) error {
	panic("unexpected call")
}

func (f *fakeMedia) CreateReplaySession(context.Context, requestcontext.RequestContext, uint64, uint64, uint64, time.Time, time.Time, string) (replaysessionentity.ReplaySession, error) {
	if f.createReplayErr != nil {
		return replaysessionentity.ReplaySession{}, f.createReplayErr
	}
	return f.replay, nil
}

func (f *fakeMedia) UpdateReplaySessionStatus(_ context.Context, _ requestcontext.RequestContext, replaySessionID uint64, status string, _ string) error {
	f.lastUpdatedReplay = replaySessionID
	f.updateReplayCalls = append(f.updateReplayCalls, status)
	return f.updateReplayErr
}

func (f *fakeMedia) ListReleasedPeriodRecordings(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return append([]periodrecordingentity.PeriodRecording(nil), f.items...), f.listErr
}

func (f *fakeMedia) ListPendingPeriodRecordings(context.Context, requestcontext.RequestContext, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return nil, nil
}

func (f *fakeMedia) GetPeriodRecording(context.Context, requestcontext.RequestContext, uint64) (periodrecordingentity.PeriodRecording, error) {
	if len(f.items) == 0 {
		return periodrecordingentity.PeriodRecording{}, nil
	}
	return f.items[0], nil
}

func (f *fakeMedia) UpdatePeriodRecordingStatus(_ context.Context, _ requestcontext.RequestContext, periodRecordingID uint64, patch schedulerrepo.PeriodRecordingUpdateStatusPatch) (bool, error) {
	f.lastUpdatedRecording = periodRecordingID
	f.updatePeriodCalls = append(f.updatePeriodCalls, patch)
	if f.updatePeriodErr != nil {
		return false, f.updatePeriodErr
	}
	return true, nil
}

func (f *fakeMedia) ListPendingConversion(context.Context, requestcontext.RequestContext, []string, uint32) ([]conversioncandidate.Candidate, error) {
	panic("unexpected call")
}

func (f *fakeMedia) MarkConversionQueued(context.Context, requestcontext.RequestContext, conversioncandidate.Candidate) error {
	panic("unexpected call")
}

func (f *fakeMedia) ListExpired(context.Context, requestcontext.RequestContext, time.Time, uint32, uint32) ([]cleanupcandidate.Candidate, error) {
	panic("unexpected call")
}

func (f *fakeMedia) DeleteMedia(context.Context, requestcontext.RequestContext, string, uint64) error {
	panic("unexpected call")
}

type fakeEngine struct {
	accepted bool
	message  string
	err      error
	input    schedulersvc.DownloadReplayInput
}

func (f *fakeEngine) StartRecord(context.Context, requestcontext.RequestContext, schedulersvc.StartRecordInput) (bool, string, uint64, error) {
	panic("unexpected call")
}

func (f *fakeEngine) DownloadReplay(_ context.Context, _ requestcontext.RequestContext, in schedulersvc.DownloadReplayInput) (bool, string, uint64, error) {
	f.input = in
	return f.accepted, f.message, in.ReplaySessionID, f.err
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

func TestRunReleasedPeriodRecordings_StartsReplayAndCompletesRequest(t *testing.T) {
	t.Parallel()

	media := &fakeMedia{
		items: []periodrecordingentity.PeriodRecording{{
			ID:        11,
			DvrID:     5,
			CameraID:  7,
			UserID:    9,
			StartTime: time.Date(2026, 3, 20, 11, 58, 0, 0, time.UTC),
			EndTime:   time.Date(2026, 3, 20, 12, 4, 0, 0, time.UTC),
			ReleaseAt: time.Date(2026, 3, 20, 12, 4, 59, 0, time.UTC),
			Status:    "scheduled",
		}},
		replay: replaysessionentity.ReplaySession{ID: 33, FilePath: "replays/33.dav"},
	}
	engine := &fakeEngine{accepted: true, message: "ok"}
	uc := RunReleasedPeriodRecordings{
		Catalog: fakeCatalog{
			dvr: runtimeentity.Dvr{ID: 5, IPAddress: "10.0.0.5"},
			camera: runtimeentity.Camera{
				ID:               7,
				DvrID:            5,
				Channel:          4,
				StreamType:       "main",
				Status:           "active",
				RecordingEnabled: true,
			},
		},
		Media:       media,
		Engine:      engine,
		Idempotency: fakeIdempotency{},
	}

	out, err := uc.Execute(context.Background(), RunInput{Now: time.Date(2026, 3, 20, 12, 5, 0, 0, time.UTC)})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if out.Started != 1 || out.Processed != 1 || out.Failed != 0 {
		t.Fatalf("output=%+v", out)
	}
	if engine.input.ReplaySessionID != 33 || engine.input.FilePath != "replays/33.dav" {
		t.Fatalf("engine input=%+v", engine.input)
	}
	if len(media.updatePeriodCalls) != 3 {
		t.Fatalf("expected 3 period updates, got %d", len(media.updatePeriodCalls))
	}
	if len(media.updateReplayCalls) != 1 || media.updateReplayCalls[0] != "downloading" {
		t.Fatalf("replay updates=%v", media.updateReplayCalls)
	}
}

func TestRunReleasedPeriodRecordings_FailsRequestWhenReplayRejected(t *testing.T) {
	t.Parallel()

	media := &fakeMedia{
		items: []periodrecordingentity.PeriodRecording{{
			ID:        11,
			DvrID:     5,
			CameraID:  7,
			StartTime: time.Date(2026, 3, 20, 11, 58, 0, 0, time.UTC),
			EndTime:   time.Date(2026, 3, 20, 12, 4, 0, 0, time.UTC),
			ReleaseAt: time.Date(2026, 3, 20, 12, 4, 59, 0, time.UTC),
			Status:    "scheduled",
		}},
		replay: replaysessionentity.ReplaySession{ID: 33, FilePath: "replays/33.dav"},
	}
	uc := RunReleasedPeriodRecordings{
		Catalog: fakeCatalog{
			dvr: runtimeentity.Dvr{ID: 5, IPAddress: "10.0.0.5"},
			camera: runtimeentity.Camera{
				ID:               7,
				DvrID:            5,
				Channel:          4,
				StreamType:       "main",
				Status:           "active",
				RecordingEnabled: true,
			},
		},
		Media:       media,
		Engine:      &fakeEngine{accepted: false, message: "rejected", err: errors.New("boom")},
		Idempotency: fakeIdempotency{},
	}

	out, err := uc.Execute(context.Background(), RunInput{Now: time.Date(2026, 3, 20, 12, 5, 0, 0, time.UTC)})
	if err == nil {
		t.Fatalf("expected error")
	}
	if out.Failed != 1 || out.Processed != 1 {
		t.Fatalf("output=%+v", out)
	}
	if len(media.updateReplayCalls) == 0 || media.updateReplayCalls[len(media.updateReplayCalls)-1] != "failed" {
		t.Fatalf("replay updates=%v", media.updateReplayCalls)
	}
}
