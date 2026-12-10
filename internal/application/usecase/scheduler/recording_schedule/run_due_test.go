package recording_schedule

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	periodrecordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	recordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording"
	recordingschedule "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording_schedule"
	replaysessionentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/replay_session"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

type fakeScheduleRepo struct {
	listDueFn   func(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]recordingschedule.Schedule, error)
	updateRunFn func(context.Context, requestcontext.RequestContext, uint64, *time.Time, time.Time) error
}

func (f fakeScheduleRepo) ListDue(ctx context.Context, rctx requestcontext.RequestContext, now time.Time, limit uint32) ([]recordingschedule.Schedule, error) {
	if f.listDueFn != nil {
		return f.listDueFn(ctx, rctx, now, limit)
	}
	return nil, nil
}

func (f fakeScheduleRepo) UpdateRun(ctx context.Context, rctx requestcontext.RequestContext, scheduleID uint64, lastRun *time.Time, nextRun time.Time) error {
	if f.updateRunFn != nil {
		return f.updateRunFn(ctx, rctx, scheduleID, lastRun, nextRun)
	}
	return nil
}

type fakeCatalogRepo struct {
	getDvrRuntimeFn func(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Dvr, error)
	getCameraFn     func(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Camera, error)
}

func (f fakeCatalogRepo) ListActiveDvrs(context.Context, requestcontext.RequestContext) ([]runtimeentity.Dvr, error) {
	return nil, nil
}

func (f fakeCatalogRepo) ListCamerasByDvr(context.Context, requestcontext.RequestContext, uint64) ([]runtimeentity.Camera, error) {
	return nil, nil
}

func (f fakeCatalogRepo) GetDvrRuntime(ctx context.Context, rctx requestcontext.RequestContext, dvrID uint64) (runtimeentity.Dvr, error) {
	if f.getDvrRuntimeFn != nil {
		return f.getDvrRuntimeFn(ctx, rctx, dvrID)
	}
	return runtimeentity.Dvr{ID: dvrID}, nil
}

func (f fakeCatalogRepo) GetCamera(ctx context.Context, rctx requestcontext.RequestContext, cameraID uint64) (runtimeentity.Camera, error) {
	if f.getCameraFn != nil {
		return f.getCameraFn(ctx, rctx, cameraID)
	}
	return runtimeentity.Camera{
		ID:               cameraID,
		Channel:          7,
		StreamType:       "main",
		Status:           "active",
		RecordingEnabled: true,
	}, nil
}

type fakeIdempotencyRepo struct {
	acquireFn  func(context.Context, requestcontext.RequestContext, string, string, string, uint32) (idempotencyrepo.AcquireStatus, map[string]any, error)
	completeFn func(context.Context, requestcontext.RequestContext, string, string, map[string]any) error
	failFn     func(context.Context, requestcontext.RequestContext, string, string, string) error
	releaseFn  func(context.Context, requestcontext.RequestContext, string, string, string) error
}

func (f fakeIdempotencyRepo) AcquireIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key, requestHash string, ttlSeconds uint32) (idempotencyrepo.AcquireStatus, map[string]any, error) {
	if f.acquireFn != nil {
		return f.acquireFn(ctx, rctx, scope, key, requestHash, ttlSeconds)
	}
	return idempotencyrepo.AcquireStatusAcquired, nil, nil
}

func (f fakeIdempotencyRepo) CompleteIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key string, response map[string]any) error {
	if f.completeFn != nil {
		return f.completeFn(ctx, rctx, scope, key, response)
	}
	return nil
}

func (f fakeIdempotencyRepo) FailIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key, errorMessage string) error {
	if f.failFn != nil {
		return f.failFn(ctx, rctx, scope, key, errorMessage)
	}
	return nil
}

func (f fakeIdempotencyRepo) ReleaseIdempotencyKey(ctx context.Context, rctx requestcontext.RequestContext, scope, key, errorMessage string) error {
	if f.releaseFn != nil {
		return f.releaseFn(ctx, rctx, scope, key, errorMessage)
	}
	return nil
}

type fakeEngine struct {
	startRecordFn func(context.Context, requestcontext.RequestContext, schedulersvc.StartRecordInput) (bool, string, uint64, error)
}

func (f fakeEngine) StartRecord(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.StartRecordInput) (bool, string, uint64, error) {
	if f.startRecordFn != nil {
		return f.startRecordFn(ctx, rctx, in)
	}
	return true, "ok", in.RecordingID, nil
}

func (fakeEngine) DownloadReplay(context.Context, requestcontext.RequestContext, schedulersvc.DownloadReplayInput) (bool, string, uint64, error) {
	return true, "ok", 0, nil
}

type fakeClock struct{ now time.Time }

func (f fakeClock) Now() time.Time { return f.now }

type fakeSchedulerMediaRepo struct {
	createScheduledRecordingFn func(context.Context, requestcontext.RequestContext, schedulerrepo.CreateScheduledRecordingInput) (recordingentity.Recording, error)
	updateRecordingStatusFn    func(context.Context, requestcontext.RequestContext, uint64, string) error
}

func (f fakeSchedulerMediaRepo) CreateScheduledRecording(ctx context.Context, rctx requestcontext.RequestContext, in schedulerrepo.CreateScheduledRecordingInput) (recordingentity.Recording, error) {
	if f.createScheduledRecordingFn != nil {
		return f.createScheduledRecordingFn(ctx, rctx, in)
	}
	return recordingentity.Recording{ID: 55, FilePath: "recordings/55.dav"}, nil
}

func (f fakeSchedulerMediaRepo) UpdateRecordingStatus(ctx context.Context, rctx requestcontext.RequestContext, recordingID uint64, status string) error {
	if f.updateRecordingStatusFn != nil {
		return f.updateRecordingStatusFn(ctx, rctx, recordingID, status)
	}
	return nil
}

func (fakeSchedulerMediaRepo) CreateReplaySession(context.Context, requestcontext.RequestContext, uint64, uint64, uint64, time.Time, time.Time, string) (replaysessionentity.ReplaySession, error) {
	return replaysessionentity.ReplaySession{}, nil
}

func (fakeSchedulerMediaRepo) UpdateReplaySessionStatus(context.Context, requestcontext.RequestContext, uint64, string, string) error {
	return nil
}

func (fakeSchedulerMediaRepo) ListReleasedPeriodRecordings(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return nil, nil
}

func (fakeSchedulerMediaRepo) ListPendingPeriodRecordings(context.Context, requestcontext.RequestContext, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return nil, nil
}

func (fakeSchedulerMediaRepo) GetPeriodRecording(context.Context, requestcontext.RequestContext, uint64) (periodrecordingentity.PeriodRecording, error) {
	return periodrecordingentity.PeriodRecording{}, nil
}

func (fakeSchedulerMediaRepo) UpdatePeriodRecordingStatus(context.Context, requestcontext.RequestContext, uint64, schedulerrepo.PeriodRecordingUpdateStatusPatch) (bool, error) {
	return true, nil
}

func (fakeSchedulerMediaRepo) ListPendingConversion(context.Context, requestcontext.RequestContext, []string, uint32) ([]conversioncandidate.Candidate, error) {
	return nil, nil
}

func (fakeSchedulerMediaRepo) MarkConversionQueued(context.Context, requestcontext.RequestContext, conversioncandidate.Candidate) error {
	return nil
}

func (fakeSchedulerMediaRepo) ListExpired(context.Context, requestcontext.RequestContext, time.Time, uint32, uint32) ([]cleanupcandidate.Candidate, error) {
	return nil, nil
}

func (fakeSchedulerMediaRepo) DeleteMedia(context.Context, requestcontext.RequestContext, string, uint64) error {
	return nil
}

func TestRunDueSchedules_ValidatesDependencies(t *testing.T) {
	_, err := (RunDueSchedules{}).Execute(context.Background(), RunDueInput{})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
}

func TestRunDueSchedules_UsesClockAndDefaultLimit(t *testing.T) {
	now := time.Date(2026, 3, 14, 10, 0, 0, 0, time.FixedZone("x", -3*3600))
	uc := RunDueSchedules{
		Schedules: fakeScheduleRepo{
			listDueFn: func(_ context.Context, rctx requestcontext.RequestContext, gotNow time.Time, limit uint32) ([]recordingschedule.Schedule, error) {
				if rctx.SourceService != sourceService {
					t.Fatalf("sourceService=%q", rctx.SourceService)
				}
				if !gotNow.Equal(now.UTC()) {
					t.Fatalf("now=%v want %v", gotNow, now.UTC())
				}
				if limit != 100 {
					t.Fatalf("limit=%d", limit)
				}
				return nil, nil
			},
		},
		Catalog:     fakeCatalogRepo{},
		Media:       fakeSchedulerMediaRepo{},
		Engine:      fakeEngine{},
		Idempotency: fakeIdempotencyRepo{},
		Clock:       fakeClock{now: now},
	}

	out, err := uc.Execute(context.Background(), RunDueInput{})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if out.Scanned != 0 {
		t.Fatalf("out=%+v", out)
	}
}

func TestRunDueSchedules_MissedWindowSkipsAndAdvancesCursor(t *testing.T) {
	now := time.Date(2026, 3, 16, 12, 0, 0, 0, time.UTC)
	schedule := dueSchedule(time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC), "10:00:00", "11:00:00")
	occurrence, err := schedulersvc.CalculateOccurrence(schedule, now)
	if err != nil {
		t.Fatalf("CalculateOccurrence error: %v", err)
	}

	var (
		gotLastRun *time.Time
		gotNextRun time.Time
		complete   map[string]any
	)

	uc := RunDueSchedules{
		Schedules: fakeScheduleRepo{
			listDueFn: func(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]recordingschedule.Schedule, error) {
				return []recordingschedule.Schedule{schedule}, nil
			},
			updateRunFn: func(_ context.Context, _ requestcontext.RequestContext, _ uint64, lastRun *time.Time, nextRun time.Time) error {
				gotLastRun = lastRun
				gotNextRun = nextRun
				return nil
			},
		},
		Catalog: fakeCatalogRepo{
			getDvrRuntimeFn: func(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Dvr, error) {
				t.Fatalf("GetDvrRuntime should not be called")
				return runtimeentity.Dvr{}, nil
			},
		},
		Media:  fakeSchedulerMediaRepo{},
		Engine: fakeEngine{},
		Idempotency: fakeIdempotencyRepo{
			completeFn: func(_ context.Context, _ requestcontext.RequestContext, _ string, _ string, response map[string]any) error {
				complete = response
				return nil
			},
		},
	}

	out, err := uc.Execute(context.Background(), RunDueInput{Now: now})
	if err != nil {
		t.Fatalf("Execute error: %v", err)
	}
	if out.Scanned != 1 || out.Skipped != 1 || out.Failed != 0 {
		t.Fatalf("out=%+v", out)
	}
	if gotLastRun == nil || !gotLastRun.Equal(occurrence.ScheduledStart) {
		t.Fatalf("lastRun=%v want %v", gotLastRun, occurrence.ScheduledStart)
	}
	if !gotNextRun.Equal(occurrence.NextRun) {
		t.Fatalf("nextRun=%v want %v", gotNextRun, occurrence.NextRun)
	}
	if complete["reason"] != "occurrence_missed" || complete["policy"] != string(schedulersvc.OccurrencePolicyMissed) {
		t.Fatalf("complete=%v", complete)
	}
}

func TestRunDueSchedules_PartialWindowClampsDurationAndPersistsEffectiveWindow(t *testing.T) {
	now := time.Date(2026, 3, 16, 10, 5, 0, 0, time.UTC)
	schedule := dueSchedule(time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC), "10:00:00", "11:00:00")
	occurrence, err := schedulersvc.CalculateOccurrence(schedule, now)
	if err != nil {
		t.Fatalf("CalculateOccurrence error: %v", err)
	}

	var (
		createIn schedulerrepo.CreateScheduledRecordingInput
		startIn  schedulersvc.StartRecordInput
		lastRun  *time.Time
		complete map[string]any
	)

	uc := RunDueSchedules{
		Schedules: fakeScheduleRepo{
			listDueFn: func(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]recordingschedule.Schedule, error) {
				return []recordingschedule.Schedule{schedule}, nil
			},
			updateRunFn: func(_ context.Context, _ requestcontext.RequestContext, _ uint64, gotLastRun *time.Time, _ time.Time) error {
				lastRun = gotLastRun
				return nil
			},
		},
		Catalog: fakeCatalogRepo{},
		Media: fakeSchedulerMediaRepo{
			createScheduledRecordingFn: func(_ context.Context, _ requestcontext.RequestContext, in schedulerrepo.CreateScheduledRecordingInput) (recordingentity.Recording, error) {
				createIn = in
				return recordingentity.Recording{ID: 77, FilePath: "recordings/77.dav"}, nil
			},
		},
		Engine: fakeEngine{
			startRecordFn: func(_ context.Context, _ requestcontext.RequestContext, in schedulersvc.StartRecordInput) (bool, string, uint64, error) {
				startIn = in
				return true, "ok", in.RecordingID, nil
			},
		},
		Idempotency: fakeIdempotencyRepo{
			completeFn: func(_ context.Context, _ requestcontext.RequestContext, _ string, _ string, response map[string]any) error {
				complete = response
				return nil
			},
		},
	}

	out, err := uc.Execute(context.Background(), RunDueInput{Now: now})
	if err != nil {
		t.Fatalf("Execute error: %v", err)
	}
	if out.Scanned != 1 || out.Started != 1 || out.Failed != 0 {
		t.Fatalf("out=%+v", out)
	}
	if createIn.StartTime != occurrence.EffectiveStart || createIn.EndTime != occurrence.EffectiveEnd || createIn.DurationSeconds != 3300 {
		t.Fatalf("createIn=%+v occurrence=%+v", createIn, occurrence)
	}
	if startIn.DurationSeconds != 3300 || startIn.RecordingID != 77 {
		t.Fatalf("startIn=%+v", startIn)
	}
	if lastRun == nil || !lastRun.Equal(occurrence.ScheduledStart) {
		t.Fatalf("lastRun=%v want %v", lastRun, occurrence.ScheduledStart)
	}
	if complete["policy"] != string(schedulersvc.OccurrencePolicyPartialCatchUp) || complete["effective_start"] != now.Format(time.RFC3339Nano) {
		t.Fatalf("complete=%v", complete)
	}
}

func TestRunDueSchedules_RetryableFailureReleasesKeyWithoutAdvancingCursor(t *testing.T) {
	now := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	schedule := dueSchedule(time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC), "10:00:00", "11:00:00")
	expectedErr := errors.New("catalog unavailable")

	var (
		updateCalled   bool
		releaseReason  string
		completeCalled bool
	)

	uc := RunDueSchedules{
		Schedules: fakeScheduleRepo{
			listDueFn: func(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]recordingschedule.Schedule, error) {
				return []recordingschedule.Schedule{schedule}, nil
			},
			updateRunFn: func(context.Context, requestcontext.RequestContext, uint64, *time.Time, time.Time) error {
				updateCalled = true
				return nil
			},
		},
		Catalog: fakeCatalogRepo{
			getDvrRuntimeFn: func(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Dvr, error) {
				return runtimeentity.Dvr{}, expectedErr
			},
		},
		Media:  fakeSchedulerMediaRepo{},
		Engine: fakeEngine{},
		Idempotency: fakeIdempotencyRepo{
			completeFn: func(context.Context, requestcontext.RequestContext, string, string, map[string]any) error {
				completeCalled = true
				return nil
			},
			releaseFn: func(_ context.Context, _ requestcontext.RequestContext, _ string, _ string, errorMessage string) error {
				releaseReason = errorMessage
				return nil
			},
		},
	}

	out, err := uc.Execute(context.Background(), RunDueInput{Now: now})
	if !errors.Is(err, expectedErr) {
		t.Fatalf("err=%v want %v", err, expectedErr)
	}
	if out.Scanned != 1 || out.Failed != 1 || out.Started != 0 {
		t.Fatalf("out=%+v", out)
	}
	if updateCalled {
		t.Fatalf("UpdateRun should not be called on retryable failure")
	}
	if completeCalled {
		t.Fatalf("CompleteIdempotencyKey should not be called on retryable failure")
	}
	if releaseReason == "" || releaseReason == "load_dvr_runtime_failed" {
		t.Fatalf("releaseReason=%q", releaseReason)
	}
}

func TestRunDueSchedules_RetriesPendingReleaseBeforeReacquiringOccurrence(t *testing.T) {
	now := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	schedule := dueSchedule(time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC), "10:00:00", "11:00:00")
	store := NewMemoryReleaseRecoveryStore()
	expectedErr := errors.New("catalog unavailable")

	var (
		acquireCalls       int
		releaseCalls       []requestcontext.RequestContext
		startCalls         int
		updateRunCalls     int
		createRecordingIDs []uint64
	)

	uc := RunDueSchedules{
		Schedules: fakeScheduleRepo{
			listDueFn: func(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]recordingschedule.Schedule, error) {
				return []recordingschedule.Schedule{schedule}, nil
			},
			updateRunFn: func(context.Context, requestcontext.RequestContext, uint64, *time.Time, time.Time) error {
				updateRunCalls++
				return nil
			},
		},
		Catalog: fakeCatalogRepo{
			getDvrRuntimeFn: func(_ context.Context, _ requestcontext.RequestContext, _ uint64) (runtimeentity.Dvr, error) {
				if acquireCalls == 1 {
					return runtimeentity.Dvr{}, expectedErr
				}
				return runtimeentity.Dvr{ID: 10}, nil
			},
		},
		Media: fakeSchedulerMediaRepo{
			createScheduledRecordingFn: func(_ context.Context, _ requestcontext.RequestContext, in schedulerrepo.CreateScheduledRecordingInput) (recordingentity.Recording, error) {
				createRecordingIDs = append(createRecordingIDs, in.ScheduleID)
				return recordingentity.Recording{ID: 91, FilePath: "recordings/91.dav"}, nil
			},
		},
		Engine: fakeEngine{
			startRecordFn: func(_ context.Context, _ requestcontext.RequestContext, in schedulersvc.StartRecordInput) (bool, string, uint64, error) {
				startCalls++
				return true, "ok", in.RecordingID, nil
			},
		},
		Idempotency: fakeIdempotencyRepo{
			acquireFn: func(_ context.Context, _ requestcontext.RequestContext, _ string, _ string, _ string, _ uint32) (idempotencyrepo.AcquireStatus, map[string]any, error) {
				acquireCalls++
				return idempotencyrepo.AcquireStatusAcquired, nil, nil
			},
			releaseFn: func(_ context.Context, rctx requestcontext.RequestContext, _ string, _ string, errorMessage string) error {
				releaseCalls = append(releaseCalls, rctx)
				switch len(releaseCalls) {
				case 1:
					if errorMessage == "" {
						t.Fatalf("expected failure message on first release")
					}
					return repositorycommon.ErrUnavailable
				case 2:
					if rctx.RequestID != "corr-1" {
						t.Fatalf("RequestID=%q want corr-1", rctx.RequestID)
					}
					if rctx.CorrelationID != "corr-2" {
						t.Fatalf("CorrelationID=%q want corr-2", rctx.CorrelationID)
					}
					return nil
				default:
					return fmt.Errorf("unexpected release call %d", len(releaseCalls))
				}
			},
		},
		ReleaseRecoveries: store,
	}

	firstCtx := appshared.WithCorrelationID(context.Background(), "corr-1")
	out, err := uc.Execute(firstCtx, RunDueInput{Now: now})
	if !errors.Is(err, expectedErr) || !errors.Is(err, repositorycommon.ErrUnavailable) {
		t.Fatalf("err=%v", err)
	}
	if out.Scanned != 1 || out.Failed != 1 || out.Started != 0 {
		t.Fatalf("first out=%+v", out)
	}
	if _, ok := store.Load(idempotencyScopeStart, buildScheduleKey(schedule.ID, now)); !ok {
		t.Fatalf("expected pending release recovery to be stored")
	}

	secondCtx := appshared.WithCorrelationID(context.Background(), "corr-2")
	out, err = uc.Execute(secondCtx, RunDueInput{Now: now})
	if err != nil {
		t.Fatalf("second Execute error: %v", err)
	}
	if out.Scanned != 1 || out.Started != 1 || out.Failed != 0 {
		t.Fatalf("second out=%+v", out)
	}
	if acquireCalls != 2 {
		t.Fatalf("acquireCalls=%d want 2", acquireCalls)
	}
	if len(releaseCalls) != 2 {
		t.Fatalf("releaseCalls=%d want 2", len(releaseCalls))
	}
	if startCalls != 1 {
		t.Fatalf("startCalls=%d want 1", startCalls)
	}
	if updateRunCalls != 1 {
		t.Fatalf("updateRunCalls=%d want 1", updateRunCalls)
	}
	if len(createRecordingIDs) != 1 || createRecordingIDs[0] != schedule.ID {
		t.Fatalf("createRecordingIDs=%v", createRecordingIDs)
	}
	if _, ok := store.Load(idempotencyScopeStart, buildScheduleKey(schedule.ID, now)); ok {
		t.Fatalf("expected pending release recovery to be cleared")
	}
}

func TestRunDueSchedules_StartSuccessStillAdvancesCursorWhenCompleteFails(t *testing.T) {
	now := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	schedule := dueSchedule(time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC), "10:00:00", "11:00:00")
	occurrence, err := schedulersvc.CalculateOccurrence(schedule, now)
	if err != nil {
		t.Fatalf("CalculateOccurrence error: %v", err)
	}
	expectedErr := errors.New("complete failed")

	var (
		lastRun  *time.Time
		released bool
	)

	uc := RunDueSchedules{
		Schedules: fakeScheduleRepo{
			listDueFn: func(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]recordingschedule.Schedule, error) {
				return []recordingschedule.Schedule{schedule}, nil
			},
			updateRunFn: func(_ context.Context, _ requestcontext.RequestContext, _ uint64, gotLastRun *time.Time, _ time.Time) error {
				lastRun = gotLastRun
				return nil
			},
		},
		Catalog: fakeCatalogRepo{},
		Media:   fakeSchedulerMediaRepo{},
		Engine:  fakeEngine{},
		Idempotency: fakeIdempotencyRepo{
			completeFn: func(context.Context, requestcontext.RequestContext, string, string, map[string]any) error {
				return expectedErr
			},
			releaseFn: func(context.Context, requestcontext.RequestContext, string, string, string) error {
				released = true
				return nil
			},
		},
	}

	out, err := uc.Execute(context.Background(), RunDueInput{Now: now})
	if !errors.Is(err, expectedErr) {
		t.Fatalf("err=%v want %v", err, expectedErr)
	}
	if out.Scanned != 1 || out.Started != 1 || out.Failed != 0 {
		t.Fatalf("out=%+v", out)
	}
	if released {
		t.Fatalf("ReleaseIdempotencyKey should not be called after a successful start")
	}
	if lastRun == nil || !lastRun.Equal(occurrence.ScheduledStart) {
		t.Fatalf("lastRun=%v want %v", lastRun, occurrence.ScheduledStart)
	}
}

func dueSchedule(nextRun time.Time, startTime, endTime string) recordingschedule.Schedule {
	return recordingschedule.Schedule{
		ID:           42,
		DvrID:        10,
		CameraID:     20,
		UserID:       30,
		ScheduleName: "weekday morning",
		Enabled:      true,
		StartTime:    startTime,
		EndTime:      endTime,
		DaysOfWeek:   []uint32{1},
		Status:       "active",
		NextRunTime:  nextRun,
	}
}

var _ appshared.Clock = fakeClock{}
