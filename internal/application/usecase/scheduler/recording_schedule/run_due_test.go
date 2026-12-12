package recording_schedule

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	recordingschedule "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording_schedule"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

type testScheduleStore struct {
	schedulerrepo.ScheduleRepository
	schedule recordingschedule.Schedule
}

func (s *testScheduleStore) ListDue(_ context.Context, _ requestcontext.RequestContext, now time.Time, _ uint32) ([]recordingschedule.Schedule, error) {
	if s.schedule.NextRunTime.After(now) {
		return nil, nil
	}
	return []recordingschedule.Schedule{s.schedule}, nil
}

type testCatalog struct {
	schedulerrepo.CatalogRepository
}

func (testCatalog) GetDvrRuntime(_ context.Context, _ requestcontext.RequestContext, id uint64) (runtimeentity.Dvr, error) {
	return runtimeentity.Dvr{ID: id}, nil
}

func (testCatalog) GetCamera(_ context.Context, _ requestcontext.RequestContext, id uint64) (runtimeentity.Camera, error) {
	return runtimeentity.Camera{ID: id, DvrID: 10, Status: "active", RecordingEnabled: true}, nil
}

type testEngine struct {
	schedulersvc.Engine
	calls      []schedulersvc.StartRecordInput
	active     map[uint64]bool
	loseReply  bool
	afterStart func()
}

func (e *testEngine) StartRecord(ctx context.Context, _ requestcontext.RequestContext, request schedulersvc.StartRecordInput) (bool, string, uint64, error) {
	if _, ok := ctx.Deadline(); !ok {
		return false, "", 0, errors.New("engine call without deadline")
	}
	e.calls = append(e.calls, request)
	message := "accepted"
	if e.active[request.RecordingID] {
		message = "already_started"
	}
	e.active[request.RecordingID] = true
	if e.afterStart != nil {
		e.afterStart()
	}
	if e.loseReply {
		e.loseReply = false
		return false, "", 0, repositorycommon.ErrUnavailable
	}
	return true, message, request.RecordingID, nil
}

type testAttempt struct {
	owner       string
	expiresAt   time.Time
	recordingID uint64
	outcome     schedulerrepo.ScheduleRunOutcome
}

type testRuns struct {
	now         time.Time
	store       *testScheduleStore
	attempts    map[time.Time]testAttempt
	allocations int
	loseClaim   bool
	losePrepare bool
	finishes    []schedulerrepo.FinishScheduleRun
}

func (r *testRuns) Claim(_ context.Context, _ requestcontext.RequestContext, ref schedulerrepo.ScheduleRunRef) (schedulerrepo.ScheduleRunClaim, error) {
	if !ref.ScheduledStart.Equal(r.store.schedule.NextRunTime) {
		return schedulerrepo.ScheduleRunClaim{Status: schedulerrepo.ScheduleRunStale}, nil
	}
	attempt := r.attempts[ref.ScheduledStart]
	if attempt.expiresAt.After(r.now) && attempt.owner != ref.AttemptToken {
		return schedulerrepo.ScheduleRunClaim{Status: schedulerrepo.ScheduleRunBusy}, nil
	}
	attempt.owner = ref.AttemptToken
	attempt.expiresAt = r.now.Add(45 * time.Second)
	r.attempts[ref.ScheduledStart] = attempt
	if r.loseClaim {
		r.loseClaim = false
		return schedulerrepo.ScheduleRunClaim{}, repositorycommon.ErrUnavailable
	}
	schedule := r.store.schedule
	return schedulerrepo.ScheduleRunClaim{
		Status: schedulerrepo.ScheduleRunAcquired, ScheduledEnd: ref.ScheduledStart.Add(time.Hour),
		DatabaseTime: r.now, LeaseExpiresAt: attempt.expiresAt,
		DvrID: schedule.DvrID, CameraID: schedule.CameraID, StartTime: schedule.StartTime,
		EndTime: schedule.EndTime, DaysOfWeek: schedule.DaysOfWeek, Outcome: attempt.outcome,
	}, nil
}

func (r *testRuns) Prepare(_ context.Context, _ requestcontext.RequestContext, ref schedulerrepo.ScheduleRunRef, _ uint32) (schedulerrepo.PreparedScheduleRecording, error) {
	attempt := r.attempts[ref.ScheduledStart]
	if attempt.owner != ref.AttemptToken || !attempt.expiresAt.After(r.now) {
		return schedulerrepo.PreparedScheduleRecording{}, repositorycommon.ErrConflict
	}
	duration := ref.ScheduledStart.Add(time.Hour).Sub(r.now) / time.Second
	if duration <= 0 {
		return schedulerrepo.PreparedScheduleRecording{DatabaseTime: r.now, Outcome: schedulerrepo.ScheduleRunSkipped}, nil
	}
	if attempt.recordingID == 0 {
		r.allocations++
		attempt.recordingID = uint64(100 + r.allocations)
	}
	attempt.expiresAt = r.now.Add(45 * time.Second)
	r.attempts[ref.ScheduledStart] = attempt
	if r.losePrepare {
		r.losePrepare = false
		return schedulerrepo.PreparedScheduleRecording{}, repositorycommon.ErrUnavailable
	}
	return schedulerrepo.PreparedScheduleRecording{
		DatabaseTime: r.now, LeaseExpiresAt: attempt.expiresAt,
		RecordingID: attempt.recordingID, FilePath: fmt.Sprintf("recordings/%d.dav", attempt.recordingID),
		DurationSeconds: uint32(duration),
	}, nil
}

func (r *testRuns) Finish(_ context.Context, _ requestcontext.RequestContext, in schedulerrepo.FinishScheduleRun) error {
	attempt := r.attempts[in.Ref.ScheduledStart]
	if attempt.owner != in.Ref.AttemptToken || !attempt.expiresAt.After(r.now) ||
		!r.store.schedule.NextRunTime.Equal(in.Ref.ScheduledStart) {
		return repositorycommon.ErrConflict
	}
	r.finishes = append(r.finishes, in)
	attempt.outcome = in.Outcome
	r.attempts[in.Ref.ScheduledStart] = attempt
	r.store.schedule.NextRunTime = in.NextRun
	return nil
}

func (r *testRuns) Release(_ context.Context, _ requestcontext.RequestContext, ref schedulerrepo.ScheduleRunRef) error {
	attempt := r.attempts[ref.ScheduledStart]
	if attempt.owner != ref.AttemptToken || !attempt.expiresAt.After(r.now) {
		return repositorycommon.ErrConflict
	}
	attempt.expiresAt = time.Time{}
	r.attempts[ref.ScheduledStart] = attempt
	return nil
}

func (r *testRuns) InitializeCursor(_ context.Context, _ requestcontext.RequestContext, _ uint64, next time.Time) (bool, error) {
	if !r.store.schedule.NextRunTime.IsZero() {
		return false, nil
	}
	r.store.schedule.NextRunTime = next
	return true, nil
}

func setupSchedule(start time.Time) (*testRuns, *testEngine, func() RunDueSchedules) {
	store := &testScheduleStore{schedule: recordingschedule.Schedule{
		ID: 42, DvrID: 10, CameraID: 20, Enabled: true, Status: "active",
		StartTime: "10:00:00", EndTime: "11:00:00", NextRunTime: start,
	}}
	runs := &testRuns{store: store, now: start, attempts: make(map[time.Time]testAttempt)}
	engine := &testEngine{active: make(map[uint64]bool)}
	return runs, engine, func() RunDueSchedules {
		return RunDueSchedules{Schedules: store, Catalog: testCatalog{}, Runs: runs, Engine: engine}
	}
}

func TestRunDueSchedulesRequiresDurableRuns(t *testing.T) {
	_, _, replica := setupSchedule(time.Time{})
	uc := replica()
	uc.Runs = nil
	if _, err := uc.Execute(context.Background(), RunDueInput{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected missing repository error, got %v", err)
	}
}

func TestRunDueSchedulesRecoversLostClaimResponse(t *testing.T) {
	start := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	runs, engine, replica := setupSchedule(start)
	runs.loseClaim = true
	if out, err := replica().Execute(context.Background(), RunDueInput{Now: runs.now}); !errors.Is(err, repositorycommon.ErrUnavailable) || out.Failed != 1 {
		t.Fatalf("lost claim response: out=%+v err=%v", out, err)
	}
	firstOwner := runs.attempts[start].owner
	replacement := replica()
	runs.now = runs.now.Add(30 * time.Second)
	if out, err := replacement.Execute(context.Background(), RunDueInput{Now: runs.now}); err != nil || out.Skipped != 1 {
		t.Fatalf("recovery while first owner is live: out=%+v err=%v", out, err)
	}
	runs.now = runs.now.Add(16 * time.Second)
	if out, err := replacement.Execute(context.Background(), RunDueInput{Now: runs.now}); err != nil || out.Started != 1 {
		t.Fatalf("recovery after short lease: out=%+v err=%v", out, err)
	}
	if len(engine.calls) != 1 || runs.allocations != 1 || !runs.store.schedule.NextRunTime.Equal(start.AddDate(0, 0, 1)) || runs.attempts[start].owner == firstOwner {
		t.Fatalf("lease recovery kept the wrong cursor, recording or token: %+v", runs)
	}
}

func TestRunDueSchedulesRecoversLostPrepareOrStartResponseWithSameID(t *testing.T) {
	for _, lost := range []string{"prepare", "start"} {
		t.Run(lost, func(t *testing.T) {
			start := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
			runs, engine, replica := setupSchedule(start)
			runs.losePrepare = lost == "prepare"
			engine.loseReply = lost == "start"
			if out, err := replica().Execute(context.Background(), RunDueInput{Now: runs.now}); !errors.Is(err, repositorycommon.ErrUnavailable) || out.Failed != 1 {
				t.Fatalf("out=%+v err=%v", out, err)
			}
			ref := runs.attempts[start]
			if ref.recordingID == 0 || runs.allocations != 1 || len(runs.finishes) != 0 {
				t.Fatalf("recording should survive a lost response: %+v", ref)
			}
			runs.now = runs.now.Add(46 * time.Second)
			if out, err := replica().Execute(context.Background(), RunDueInput{Now: runs.now}); err != nil || out.Started != 1 {
				t.Fatalf("recovery out=%+v err=%v", out, err)
			}
			for _, call := range engine.calls {
				if call.RecordingID != ref.recordingID {
					t.Fatalf("started with new recording ID: %+v", call)
				}
			}
			expectedCalls := 1
			if lost == "start" {
				expectedCalls = 2
			}
			if len(engine.calls) != expectedCalls || len(engine.active) != 1 || runs.allocations != 1 || len(runs.finishes) != 1 {
				t.Fatalf("recordings=%d calls=%v active=%+v finishes=%+v", runs.allocations, engine.calls, engine.active, runs.finishes)
			}
		})
	}
}

func TestRunDueSchedulesExpiredOwnerCannotFinalizeAfterAcceptedStart(t *testing.T) {
	start := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	runs, engine, replica := setupSchedule(start)
	engine.afterStart = func() { runs.now = runs.now.Add(46 * time.Second) }
	if out, err := replica().Execute(context.Background(), RunDueInput{Now: runs.now}); err != nil || out.Skipped != 1 {
		t.Fatalf("expired attempt was not fenced: out=%+v err=%v", out, err)
	}
	if !runs.store.schedule.NextRunTime.Equal(start) || len(runs.finishes) != 0 {
		t.Fatalf("expired attempt advanced the cursor: %+v", runs.finishes)
	}
	engine.afterStart = nil
	if out, err := replica().Execute(context.Background(), RunDueInput{Now: runs.now}); err != nil || out.Started != 1 {
		t.Fatalf("replacement attempt failed: out=%+v err=%v", out, err)
	}
	if len(engine.calls) != 2 || len(engine.active) != 1 || runs.allocations != 1 {
		t.Fatalf("active=%v allocated=%d calls=%v", engine.active, runs.allocations, engine.calls)
	}
}

func TestRunDueSchedulesSkipsExpiredBacklogAndResumesCurrentWindow(t *testing.T) {
	start := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	runs, engine, replica := setupSchedule(start)
	runs.now = start.AddDate(0, 0, 7).Add(time.Minute)
	uc := replica()
	if out, err := uc.Execute(context.Background(), RunDueInput{Now: runs.now}); err != nil || out.Skipped != 1 {
		t.Fatalf("skipping expired run: out=%+v err=%v", out, err)
	}
	if !runs.store.schedule.NextRunTime.Equal(start.AddDate(0, 0, 7)) || runs.allocations != 0 {
		t.Fatalf("wrong catch-up cursor=%v allocations=%d", runs.store.schedule.NextRunTime, runs.allocations)
	}
	if out, err := uc.Execute(context.Background(), RunDueInput{Now: runs.now}); err != nil || out.Started != 1 {
		t.Fatalf("starting current run: out=%+v err=%v", out, err)
	}
	if len(engine.calls) != 1 || engine.calls[0].DurationSeconds > 3540 {
		t.Fatalf("schedule window was not clamped: %+v", engine.calls)
	}
}

func TestRunDueSchedulesAdvancesResolvedOccurrenceWithoutCallingEngine(t *testing.T) {
	start := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	runs, engine, replica := setupSchedule(start)
	runs.attempts[start] = testAttempt{recordingID: 22, outcome: schedulerrepo.ScheduleRunStarted}
	result, err := replica().Execute(context.Background(), RunDueInput{Now: runs.now})
	if err != nil || result.Skipped != 1 || len(engine.calls) != 0 || len(runs.finishes) != 1 ||
		runs.finishes[0].Outcome != schedulerrepo.ScheduleRunStarted || runs.allocations != 0 {
		t.Fatalf("terminal outcome was not recovered: output=%+v err=%v finishes=%+v starts=%+v", result, err, runs.finishes, engine.calls)
	}
}
