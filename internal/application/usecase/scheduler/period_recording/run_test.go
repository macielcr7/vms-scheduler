package period_recording

import (
	"context"
	"errors"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	periodrecording "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	repo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	svc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

type runFake struct {
	item       repo.PeriodRun
	ids        []uint64
	claimedIDs []uint64
	owners     []string
	finishes   []bool
	finishOK   bool
	markFails  bool
	marks      []string
	messages   []string
	ttl        uint32
}

func (f *runFake) ListDuePeriodRuns(context.Context, requestcontext.RequestContext, uint32) (repo.DuePeriodRuns, error) {
	return repo.DuePeriodRuns{IDs: f.ids}, nil
}
func (*runFake) SchedulePeriodRun(context.Context, requestcontext.RequestContext, uint64) (bool, error) {
	panic("unexpected")
}
func (f *runFake) ClaimPeriodRun(_ context.Context, _ requestcontext.RequestContext, id uint64, owner string, ttl uint32) (repo.PeriodRun, error) {
	f.ttl = ttl
	f.claimedIDs = append(f.claimedIDs, id)
	f.owners = append(f.owners, owner)
	return f.item, nil
}
func (f *runFake) FinishPeriodRun(_ context.Context, _ requestcontext.RequestContext, _ uint64, owner string, replayID uint64, failed, markAttempt bool, message string) (bool, error) {
	if replayID != f.item.ReplaySessionID {
		panic("wrong replay")
	}
	if owner != f.owners[len(f.owners)-1] {
		panic("wrong owner")
	}
	if markAttempt {
		f.marks = append(f.marks, message)
		if f.markFails {
			return false, nil
		}
		f.item.ReplayProvenUnstarted = false
		return f.finishOK, nil
	}
	f.finishes = append(f.finishes, failed)
	f.messages = append(f.messages, message)
	return f.finishOK, nil
}

type catalogFake struct {
	repo.CatalogRepository
	camera          *runtimeentity.Camera
	afterCameraRead func()
}

func (catalogFake) GetDvrRuntime(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Dvr, error) {
	return runtimeentity.Dvr{ID: 5}, nil
}
func (f catalogFake) GetCamera(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Camera, error) {
	if f.camera != nil {
		camera := *f.camera
		if f.afterCameraRead != nil {
			f.afterCameraRead()
		}
		return camera, nil
	}
	return runtimeentity.Camera{ID: 7, DvrID: 5, Status: "active", RecordingEnabled: true}, nil
}

type engineFake struct {
	inputs     []svc.DownloadReplayInput
	err        error
	accepted   bool
	message    string
	onDownload func()
}

func (*engineFake) StartRecord(context.Context, requestcontext.RequestContext, svc.StartRecordInput) (bool, string, uint64, error) {
	panic("unexpected")
}
func (e *engineFake) DownloadReplay(_ context.Context, _ requestcontext.RequestContext, in svc.DownloadReplayInput) (bool, string, uint64, error) {
	if e.onDownload != nil {
		e.onDownload()
	}
	e.inputs = append(e.inputs, in)
	return e.accepted, e.message, in.ReplaySessionID, e.err
}
func claimed() repo.PeriodRun {
	return repo.PeriodRun{Acquired: true, ReplayProofSupported: true, ReplayProvenUnstarted: true, ReplayStatus: "pending", ReplayFilePath: "replays/33.dav", PeriodRecording: periodrecording.PeriodRecording{ID: 11, DvrID: 5, CameraID: 7, ReplaySessionID: 33, Status: "processing", StartTime: time.Now(), EndTime: time.Now().Add(time.Minute)}}
}

func TestAutoRecoveryCapacityRequiresExplicitRejection(t *testing.T) {
	for _, failure := range []error{nil, context.DeadlineExceeded} {
		item := claimed()
		item.AutoRecoveryChannel = new(uint32)
		runs := &runFake{item: item, finishOK: true}
		engine := &engineFake{err: failure, message: "replay_capacity_reached"}
		uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{}, Engine: engine}
		err := uc.ExecuteByID(t.Context(), item.ID)
		if !errors.Is(err, failure) || len(runs.marks) != 2 {
			t.Fatal(runs.marks, err)
		}
		rearmed := runs.marks[1] == "engine_rejected_before_start: replay_capacity_reached"
		if rearmed != (failure == nil) {
			t.Fatal(runs.marks)
		}
	}
}

func TestRetryAfterAmbiguousEngineResultReusesReplay(t *testing.T) {
	runs := &runFake{item: claimed(), finishOK: true}
	engine := &engineFake{err: context.DeadlineExceeded}
	engine.onDownload = func() {
		if len(runs.marks) == 0 || runs.item.ReplayProvenUnstarted {
			t.Fatal("engine called before durable attempt")
		}
	}
	uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{}, Engine: engine}
	if err := uc.ExecuteByID(context.Background(), 11); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first error %v", err)
	}
	if len(runs.finishes) != 0 || len(runs.marks) != 2 || runs.marks[1] != "engine_attempt_uncertain: engine_response_unknown" {
		t.Fatalf("ambiguous result finalized or reason lost: finishes=%v marks=%v", runs.finishes, runs.marks)
	}
	// This represents redelivery after the database lease has expired.
	engine.err = nil
	engine.accepted = true
	if err := uc.ExecuteByID(context.Background(), 11); err != nil {
		t.Fatal(err)
	}
	if len(engine.inputs) != 2 || engine.inputs[0].ReplaySessionID != 33 || engine.inputs[1].ReplaySessionID != 33 || len(runs.finishes) != 1 || runs.finishes[0] {
		t.Fatalf("inputs=%+v finishes=%v", engine.inputs, runs.finishes)
	}
	if runs.owners[0] == runs.owners[1] {
		t.Fatal("claims reused owner token")
	}
}
func TestKnownReplayStatusSkipsEngine(t *testing.T) {
	for _, status := range []string{"downloading", "completed", "failed"} {
		t.Run(status, func(t *testing.T) {
			item := claimed()
			item.ReplayStatus = status
			runs := &runFake{item: item, finishOK: true}
			engine := &engineFake{}
			uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{}, Engine: engine}
			if err := uc.ExecuteByID(context.Background(), 11); err != nil {
				t.Fatal(err)
			}
			if len(engine.inputs) != 0 || len(runs.finishes) != 1 || runs.finishes[0] != (status == "failed") {
				t.Fatalf("inputs=%v finishes=%v", engine.inputs, runs.finishes)
			}
		})
	}
}
func TestBusyClaimAndRejectedEngineRemainRecoverable(t *testing.T) {
	for _, message := range []string{"replay_transition_in_progress", "media_finalization_in_progress"} {
		t.Run(message, func(t *testing.T) {
			runs := &runFake{item: claimed(), finishOK: true}
			engine := &engineFake{message: message}
			uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{}, Engine: engine}
			if err := uc.ExecuteByID(context.Background(), 11); err == nil {
				t.Fatal("expected retryable error")
			}
			if len(runs.finishes) != 0 {
				t.Fatal("rejection finalized")
			}
		})
	}
	runs := &runFake{item: repo.PeriodRun{PeriodRecording: periodrecording.PeriodRecording{Status: "processing"}}}
	uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{}, Engine: &engineFake{}}
	if err := uc.ExecuteByID(context.Background(), 11); err != nil {
		t.Fatalf("busy durable claim should defer to scanner: %v", err)
	}
}
func TestScannerProcessesDatabaseIDs(t *testing.T) {
	runs := &runFake{ids: []uint64{11, 12}, item: claimed(), finishOK: true}
	engine := &engineFake{accepted: true}
	uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{}, Engine: engine}
	out, err := uc.Execute(context.Background(), RunInput{})
	if err != nil {
		t.Fatal(err)
	}
	if out.Scanned != 2 || len(runs.claimedIDs) != 2 || runs.claimedIDs[0] != 11 || runs.claimedIDs[1] != 12 {
		t.Fatalf("out=%+v ids=%v", out, runs.claimedIDs)
	}
}

func TestCatalogRejectionUsesProofOfNoDispatch(t *testing.T) {
	cameras := map[string]runtimeentity.Camera{
		"different DVR":      {ID: 7, DvrID: 9, Status: "active", RecordingEnabled: true},
		"disabled":           {ID: 7, DvrID: 5, Status: "disabled", RecordingEnabled: true},
		"recording disabled": {ID: 7, DvrID: 5, Status: "active", RecordingEnabled: false},
	}
	for name, camera := range cameras {
		for _, proven := range []bool{true, false} {
			t.Run(name+map[bool]string{true: "/unstarted", false: "/uncertain"}[proven], func(t *testing.T) {
				item := claimed()
				item.ReplayProvenUnstarted = proven
				runs := &runFake{item: item, finishOK: true}
				engine := &engineFake{accepted: true}
				uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{camera: &camera}, Engine: engine}
				err := uc.ExecuteByID(context.Background(), 11)
				if len(engine.inputs) != 0 {
					t.Fatal("engine called with rejected camera")
				}
				if proven {
					if err != nil || len(runs.finishes) != 1 || !runs.finishes[0] || runs.messages[0] != "camera_not_recordable" || len(runs.marks) != 0 {
						t.Fatalf("err=%v finishes=%v messages=%v marks=%v", err, runs.finishes, runs.messages, runs.marks)
					}
				} else if err == nil || len(runs.finishes) != 0 || len(runs.marks) != 1 || runs.marks[0] != "engine_attempt_uncertain: camera_not_recordable" {
					t.Fatalf("err=%v finishes=%v marks=%v", err, runs.finishes, runs.marks)
				}
			})
		}
	}
}

func TestAutoRecoveryChannelSnapshotPreventsDispatchToChangedCamera(t *testing.T) {
	channelA := uint32(0) // Channel zero is a valid snapshot, not an absent value.
	item := claimed()
	item.AutoRecoveryChannel = &channelA
	camera := runtimeentity.Camera{ID: 7, DvrID: 5, Channel: 1, Status: "active", RecordingEnabled: true}
	runs := &runFake{item: item, finishOK: true}
	engine := &engineFake{accepted: true}
	engine.onDownload = func() {
		if camera.Channel == channelA {
			t.Fatal("worker dispatched the stale channel after camera returned to channel A")
		}
	}
	catalog := catalogFake{camera: &camera, afterCameraRead: func() { camera.Channel = channelA }}
	uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalog, Engine: engine}

	if err := uc.ExecuteByID(context.Background(), 11); err != nil {
		t.Fatal(err)
	}
	if len(engine.inputs) != 0 {
		t.Fatalf("engine received replay on changed channel: %+v", engine.inputs)
	}
	if len(runs.finishes) != 1 || !runs.finishes[0] || len(runs.messages) != 1 || runs.messages[0] != "camera_not_recordable" {
		t.Fatalf("changed camera was not finalized as unrecordable: finishes=%v messages=%v", runs.finishes, runs.messages)
	}
}

func TestAutoRecoveryChannelSnapshotAcceptsMatchingZeroChannel(t *testing.T) {
	channelZero := uint32(0)
	item := claimed()
	item.AutoRecoveryChannel = &channelZero
	camera := runtimeentity.Camera{ID: 7, DvrID: 5, Channel: 0, Status: "active", RecordingEnabled: true}
	runs := &runFake{item: item, finishOK: true}
	engine := &engineFake{accepted: true}
	uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{camera: &camera}, Engine: engine}

	if err := uc.ExecuteByID(context.Background(), 11); err != nil {
		t.Fatal(err)
	}
	if len(engine.inputs) != 1 || engine.inputs[0].Channel != 0 {
		t.Fatalf("matching zero channel was rejected or changed: %+v", engine.inputs)
	}
}

func TestExpiredOwnerOrOldDatabaseCannotDispatch(t *testing.T) {
	for _, unsupported := range []bool{false, true} {
		item := claimed()
		item.ReplayProofSupported = !unsupported
		runs := &runFake{item: item, finishOK: true, markFails: !unsupported}
		engine := &engineFake{accepted: true}
		uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{}, Engine: engine}
		if err := uc.ExecuteByID(context.Background(), 11); err == nil || len(engine.inputs) != 0 || len(runs.finishes) != 0 {
			t.Fatalf("unsupported=%v err=%v inputs=%v finishes=%v", unsupported, err, engine.inputs, runs.finishes)
		}
	}
}

func TestLargeTimeoutClampedToLease(t *testing.T) {
	runs := &runFake{item: claimed(), finishOK: true}
	engine := &engineFake{accepted: true}
	uc := RunReleasedPeriodRecordings{Runs: runs, Catalog: catalogFake{}, Engine: engine, ExecutionTimeout: 2 * time.Hour}
	if err := uc.ExecuteByID(context.Background(), 11); err != nil || runs.ttl != 3600 || len(engine.inputs) != 1 {
		t.Fatalf("ttl=%d inputs=%v err=%v", runs.ttl, engine.inputs, err)
	}
}
