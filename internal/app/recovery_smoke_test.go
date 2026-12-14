//go:build integration

package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	catalogpb "github.com/macielcr7/vms-proto-go/gen/database/catalog"
	idempotencypb "github.com/macielcr7/vms-proto-go/gen/database/idempotency"
	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	schedulepb "github.com/macielcr7/vms-proto-go/gen/database/schedule_run"
	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	enginepb "github.com/macielcr7/vms-proto-go/gen/engine"
	"github.com/macielcr7/vms-scheduler/internal/config"
)

type recoverySmokeEngine struct {
	enginepb.UnimplementedVmsEngineServiceServer
	mu          sync.Mutex
	recordings  []uint64
	ends        []time.Time
	replays     []uint64
	replayTimes []time.Time
}

func (e *recoverySmokeEngine) StartRecord(_ context.Context, req *enginepb.StartRecordRequest) (*enginepb.StartRecordResponse, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.recordings = append(e.recordings, req.GetRecordingId())
	if req.GetScheduledEnd() != nil {
		e.ends = append(e.ends, req.GetScheduledEnd().AsTime())
	} else {
		e.ends = append(e.ends, time.Time{})
	}
	if len(e.recordings) == 1 {
		return nil, status.Error(codes.Unavailable, "response lost after admission")
	}
	return &enginepb.StartRecordResponse{Accepted: true, RecordingId: req.GetRecordingId(), Message: "already_started"}, nil
}

func (e *recoverySmokeEngine) scheduledEnds() []time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]time.Time(nil), e.ends...)
}

func (e *recoverySmokeEngine) DownloadReplay(_ context.Context, req *enginepb.DownloadReplayRequest) (*enginepb.DownloadReplayResponse, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.replays = append(e.replays, req.GetReplaySessionId())
	e.replayTimes = append(e.replayTimes, time.Now().UTC())
	return &enginepb.DownloadReplayResponse{Accepted: true, ReplaySessionId: req.GetReplaySessionId()}, nil
}

func (e *recoverySmokeEngine) replayStartedAt(id uint64) time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	for index, replayID := range e.replays {
		if replayID == id {
			return e.replayTimes[index]
		}
	}
	return time.Time{}
}

func (e *recoverySmokeEngine) calls() (recordings, replays []uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]uint64(nil), e.recordings...), append([]uint64(nil), e.replays...)
}

func TestSchedulerRecoverySmoke(t *testing.T) {
	ctx := t.Context()
	databaseAddr := os.Getenv("VMS_SCHEDULER_SMOKE_DB_GRPC_ADDR")
	rabbitURL := os.Getenv("VMS_SCHEDULER_SMOKE_RABBITMQ_URL")
	if databaseAddr == "" || rabbitURL == "" {
		t.Fatal("set the Database and RabbitMQ addresses for an isolated smoke environment")
	}

	db, err := grpc.NewClient(databaseAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	media := mediapb.NewVmsDatabaseMediaServiceClient(db)
	schedules := schedulepb.NewVmsDatabaseScheduleRunServiceClient(db)
	rctx := &commonpb.RequestContext{SourceService: "vms-scheduler", RequestId: uuid.NewString()}
	catalog := catalogpb.NewVmsDatabaseCatalogServiceClient(db)
	dvrID, cameraID := createRecoverySmokeCatalog(t, catalog, rctx)
	disabled, err := catalog.CreateCamera(ctx, &catalogpb.CreateCameraRequest{
		Context: rctx, DvrId: dvrID, Channel: 2, Name: "Scheduler smoke inactive camera",
		StreamType: commonpb.StreamType_STREAM_TYPE_MAIN, Status: commonpb.CameraStatus_CAMERA_STATUS_INACTIVE,
	})
	if err != nil || disabled.GetCamera().GetId() == 0 {
		t.Fatalf("create inactive camera fixture: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	engine := &recoverySmokeEngine{}
	server := grpc.NewServer()
	enginepb.RegisterVmsEngineServiceServer(server, engine)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	cfg := config.Config{
		LogLevel: "warn", DatabaseGRPCAddr: databaseAddr, DatabaseGRPCDialTimeout: 5 * time.Second,
		EngineGRPCAddr: listener.Addr().String(), EngineGRPCDialTimeout: 5 * time.Second, EngineRoutingMode: "single",
		RabbitMQURL: rabbitURL, RabbitMQReconnectDelay: time.Second, MediaStorageDriver: "local", MediaBasePath: t.TempDir(),
		DepsTimeout: time.Second, ShutdownTimeout: 5 * time.Second, JobTimeout: 5 * time.Second,
		DueScanSchedule: "@every 1s", PeriodRecordingEnabled: true, PeriodRecordingSchedule: "@every 1s",
		DeviceHealthSnapshotSchedule: "@every 24h", ReconcileSchedule: "@every 24h",
		CleanupSchedule: "@every 24h", RebalanceAnalysisSchedule: "@every 24h", CoordinationMode: "standalone",
		JobBatchLimit: 20,
	}

	start := time.Now().UTC().Add(-10 * time.Second).Truncate(time.Second)
	scheduleID := createRecoverySmokeSchedule(t, media, rctx, dvrID, cameraID, start)
	legacyKey := fmt.Sprintf("schedule:%d:%s", scheduleID, start.Format(time.RFC3339))
	legacy, err := idempotencypb.NewVmsDatabaseIdempotencyServiceClient(db).AcquireIdempotencyKey(ctx, &idempotencypb.AcquireIdempotencyKeyRequest{
		Context: rctx, Scope: "scheduler.start_record", IdempotencyKey: legacyKey, TtlSeconds: 7 * 24 * 60 * 60,
	})
	if err != nil || legacy.GetStatus() != idempotencypb.AcquireStatus_ACQUIRE_STATUS_ACQUIRED {
		t.Fatalf("fixture for legacy reservation: %v, %v", legacy.GetStatus(), err)
	}

	lost := &schedulepb.ScheduleRunRef{ScheduleId: scheduleID, ScheduledStart: timestamppb.New(start), AttemptToken: uuid.NewString()}
	reserved, err := schedules.ClaimScheduleRun(ctx, &schedulepb.ClaimScheduleRunRequest{Context: rctx, Run: lost})
	if err != nil || reserved.GetStatus() != schedulepb.ScheduleRunClaimStatus_SCHEDULE_RUN_CLAIM_STATUS_ACQUIRED {
		t.Fatalf("reserve occurrence before the first scheduler disappears: %v, %v", reserved.GetStatus(), err)
	}
	contender := &schedulepb.ScheduleRunRef{ScheduleId: scheduleID, ScheduledStart: timestamppb.New(start), AttemptToken: uuid.NewString()}
	busy, err := schedules.ClaimScheduleRun(ctx, &schedulepb.ClaimScheduleRunRequest{Context: rctx, Run: contender})
	if err != nil || busy.GetStatus() != schedulepb.ScheduleRunClaimStatus_SCHEDULE_RUN_CLAIM_STATUS_BUSY {
		t.Fatalf("another owner acquired a live reservation: %v, %v", busy.GetStatus(), err)
	}

	// Each recovery path needs its own interval. The database reuses the
	// existing request for the same DVR, camera and interval.
	due := start.Add(-time.Minute)
	queuedStart := start.Add(-2 * time.Hour)
	queuedID := createRecoverySmokePeriod(t, media, rctx, dvrID, cameraID, queuedStart, due)
	if duplicate := createRecoverySmokePeriod(t, media, rctx, dvrID, cameraID, queuedStart, due); duplicate != queuedID {
		t.Fatalf("duplicate request created another period: got %d want %d", duplicate, queuedID)
	}
	changeRecoverySmokePeriod(t, media, rctx, queuedID, mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_SCHEDULED, nil)

	orphanStart := start.Add(-time.Hour)
	orphanID := createRecoverySmokePeriod(t, media, rctx, dvrID, cameraID, orphanStart, due)
	if orphanID == queuedID {
		t.Fatal("distinct recovery intervals share a period ID")
	}
	orphanReplay, err := media.CreateReplaySession(ctx, &mediapb.CreateReplaySessionRequest{
		Context: rctx, DvrId: dvrID, CameraId: cameraID,
		StartTime: timestamppb.New(orphanStart), EndTime: timestamppb.New(orphanStart.Add(10 * time.Minute)),
	})
	if err != nil || orphanReplay.GetReplaySession().GetId() == 0 {
		t.Fatalf("fixture for previously linked replay: %v", err)
	}
	orphanReplayID := orphanReplay.GetReplaySession().GetId()
	changeRecoverySmokePeriod(t, media, rctx, orphanID, mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_PROCESSING, &orphanReplayID)
	invalidID := createRecoverySmokePeriod(t, media, rctx, dvrID, disabled.GetCamera().GetId(), queuedStart, due)

	stopFirst := startRecoverySmokeScheduler(t, cfg)
	stopSecond := startRecoverySmokeScheduler(t, cfg)

	waitRecoverySmoke(t, "inactive camera failure persisted", 20*time.Second, func(ctx context.Context) bool {
		reply, err := media.GetPeriodRecording(ctx, &mediapb.GetPeriodRecordingRequest{Context: rctx, PeriodRecordingId: invalidID})
		item := reply.GetPeriodRecording()
		return err == nil && item.GetStatus() == mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_FAILED &&
			item.GetStatusMessage() == "camera_not_recordable"
	})
	t.Log("An invalid camera was resolved with a durable failure reason")

	waitRecoverySmoke(t, "cursor advances after lease expiry and a lost Engine response", 2*time.Minute, func(ctx context.Context) bool {
		reply, err := media.ListRecordingSchedules(ctx, &mediapb.ListRecordingSchedulesRequest{
			Context: rctx, ScheduleId: scheduleID, Page: 1, PerPage: 10,
		})
		return err == nil && len(reply.GetItems()) == 1 && reply.GetItems()[0].GetNextRunTime().AsTime().After(start)
	})

	records, err := media.ListRecordings(ctx, &mediapb.ListRecordingsRequest{
		Context: rctx, DvrId: dvrID, CameraId: cameraID, Page: 1, PerPage: 20,
	})
	if err != nil || records.GetTotal() != 1 || len(records.GetItems()) != 1 {
		t.Fatalf("expected exactly one persisted recording, total=%d, err=%v", records.GetTotal(), err)
	}
	recordingID := records.GetItems()[0].GetId()
	recordingCalls, _ := engine.calls()
	if len(recordingCalls) != 2 || recordingCalls[0] != recordingID || recordingCalls[1] != recordingID {
		t.Fatalf("start retried with a different recording ID: calls=%v persisted=%d", recordingCalls, recordingID)
	}
	ends := engine.scheduledEnds()
	if len(ends) != 2 || !ends[0].Equal(start.Add(5*time.Minute)) || !ends[1].Equal(start.Add(5*time.Minute)) {
		t.Fatalf("scheduled_end was not preserved across Engine retries: %v", ends)
	}
	t.Log("MySQL lease expired, the cursor advanced and the recording ID survived an ambiguous Engine reply")

	queuedReplayID := waitRecoverySmokePeriod(t, media, rctx, queuedID)
	if got := waitRecoverySmokePeriod(t, media, rctx, orphanID); got != orphanReplayID {
		t.Fatalf("existing replay replaced on recovery: got %d want %d", got, orphanReplayID)
	}
	assertRecoverySmokeDownloads(t, engine, queuedReplayID, orphanReplayID)
	t.Log("Cron recovered scheduled work without a RabbitMQ message and resumed an orphan using its linked replay")
	stopSecond()
	stopFirst()

	cfg.PeriodRecordingSchedule = "@every 24h"
	cfg.DueScanSchedule = "@every 24h"
	stopRabbit := startRecoverySmokeScheduler(t, cfg)
	messageID := createRecoverySmokePeriod(t, media, rctx, dvrID, cameraID, start.Add(-3*time.Hour), due)
	broker := publishRecoverySmokeDeliveries(t, rabbitURL, messageID)
	replayID := waitRecoverySmokePeriod(t, media, rctx, messageID)
	waitRecoverySmoke(t, "release queue drains", 10*time.Second, func(context.Context) bool {
		queue, err := broker.QueueInspect("vms.scheduler.period_recording.release")
		return err == nil && queue.Messages == 0
	})
	stopRabbit()
	assertRecoverySmokeDownloads(t, engine, queuedReplayID, orphanReplayID, replayID)
	t.Log("RabbitMQ delivered duplicate release notifications and the consumer started one replay")
}

// The delay queue preserves arrival order, so the second message remains behind
// the first even after its own TTL. Database recovery must release it by ID.
func TestSchedulerInvertedPeriodDeadlinesSmoke(t *testing.T) {
	databaseAddr, rabbitURL := os.Getenv("VMS_SCHEDULER_SMOKE_DB_GRPC_ADDR"), os.Getenv("VMS_SCHEDULER_SMOKE_RABBITMQ_URL")
	if databaseAddr == "" || rabbitURL == "" {
		t.Fatal("set the Database and RabbitMQ addresses for an isolated smoke environment")
	}
	db, err := grpc.NewClient(databaseAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	media := mediapb.NewVmsDatabaseMediaServiceClient(db)
	rctx := &commonpb.RequestContext{SourceService: "vms-scheduler", RequestId: uuid.NewString()}
	dvrID, cameraID := createRecoverySmokeCatalog(t, catalogpb.NewVmsDatabaseCatalogServiceClient(db), rctx)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	engine := &recoverySmokeEngine{}
	server := grpc.NewServer()
	enginepb.RegisterVmsEngineServiceServer(server, engine)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	broker, err := amqp.Dial(rabbitURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = broker.Close() })
	channel, err := broker.Channel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = channel.Close() })
	for _, exchange := range []string{"vms.jobs.delay", "vms.jobs.release"} {
		if err := channel.ExchangeDeclare(exchange, "direct", true, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
	}
	queue, err := channel.QueueDeclare("vms.scheduler.period_recording.delay", true, false, false, false, amqp.Table{"x-dead-letter-exchange": "vms.jobs.release", "x-dead-letter-routing-key": "period_recording.release"})
	if err != nil {
		t.Fatal(err)
	}
	if queue.Messages != 0 {
		t.Fatal("dedicated delay queue must be empty before the smoke test")
	}
	if _, err := channel.QueueDeclare("vms.scheduler.period_recording.release", true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := channel.QueueBind("vms.scheduler.period_recording.delay", "period_recording.delay", "vms.jobs.delay", false, nil); err != nil {
		t.Fatal(err)
	}
	if err := channel.QueueBind("vms.scheduler.period_recording.release", "period_recording.release", "vms.jobs.release", false, nil); err != nil {
		t.Fatal(err)
	}
	if err := channel.Confirm(false); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	farAt, nearAt := now.Add(2*time.Minute), now.Add(6*time.Second)
	farID := createRecoverySmokePeriod(t, media, rctx, dvrID, cameraID, now.Add(-2*time.Hour), farAt)
	nearID := createRecoverySmokePeriod(t, media, rctx, dvrID, cameraID, now.Add(-time.Hour), nearAt)
	if farID == nearID {
		t.Fatal("inverted deadlines require two distinct period requests")
	}
	for _, item := range []struct {
		id        uint64
		releaseAt *time.Time
	}{{farID, &farAt}, {nearID, &nearAt}} {
		persisted, err := media.GetPeriodRecording(t.Context(), &mediapb.GetPeriodRecordingRequest{Context: rctx, PeriodRecordingId: item.id})
		if err != nil || persisted.GetPeriodRecording().GetReleaseAt() == nil {
			t.Fatalf("read persisted release_at: %v", err)
		}
		*item.releaseAt = persisted.GetPeriodRecording().GetReleaseAt().AsTime()
	}
	for _, id := range []uint64{farID, nearID} {
		changeRecoverySmokePeriod(t, media, rctx, id, mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_SCHEDULED, nil)
	}
	// No purge: remove only this test's messages from the dedicated queues.
	t.Cleanup(func() {
		wanted := map[uint64]bool{farID: true, nearID: true}
		until := time.Now().Add(2 * time.Second)
		for len(wanted) > 0 && time.Now().Before(until) {
			found := false
			for _, name := range []string{"vms.scheduler.period_recording.delay", "vms.scheduler.period_recording.release"} {
				delivery, ok, err := channel.Get(name, false)
				if err != nil || !ok {
					continue
				}
				var payload struct {
					ID uint64 `json:"period_recording_id"`
				}
				if json.Unmarshal(delivery.Body, &payload) != nil || !wanted[payload.ID] {
					_ = delivery.Nack(false, true)
					t.Errorf("unexpected message in dedicated queue %s", name)
					return
				}
				_ = delivery.Ack(false)
				delete(wanted, payload.ID)
				found = true
			}
			if !found {
				time.Sleep(20 * time.Millisecond)
			}
		}
	})
	for _, item := range []struct {
		id        uint64
		releaseAt time.Time
	}{{farID, farAt}, {nearID, nearAt}} {
		body, _ := json.Marshal(map[string]any{"period_recording_id": item.id, "release_at": item.releaseAt.Format(time.RFC3339)})
		ttl := time.Until(item.releaseAt).Milliseconds()
		if ttl < 1 {
			t.Fatal("fixture release time already elapsed")
		}
		confirmation, err := channel.PublishWithDeferredConfirm("vms.jobs.delay", "period_recording.delay", true, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Expiration: fmt.Sprint(ttl), Body: body})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		acked, err := confirmation.WaitContext(ctx)
		cancel()
		if err != nil || !acked {
			t.Fatalf("delay confirmation: ack=%v err=%v", acked, err)
		}
	}
	cfg := config.Config{LogLevel: "warn", DatabaseGRPCAddr: databaseAddr, DatabaseGRPCDialTimeout: 5 * time.Second,
		EngineGRPCAddr: listener.Addr().String(), EngineGRPCDialTimeout: 5 * time.Second, EngineRoutingMode: "single",
		RabbitMQURL: rabbitURL, RabbitMQReconnectDelay: time.Second, MediaStorageDriver: "local", MediaBasePath: t.TempDir(),
		DepsTimeout: time.Second, ShutdownTimeout: 5 * time.Second, JobTimeout: 5 * time.Second,
		DueScanSchedule: "@every 24h", PeriodRecordingEnabled: true, PeriodRecordingSchedule: "@every 1s",
		DeviceHealthSnapshotSchedule: "@every 1s", ReconcileSchedule: "@every 24h", CleanupSchedule: "@every 24h",
		RebalanceAnalysisSchedule: "@every 24h", CoordinationMode: "standalone", JobBatchLimit: 20}
	stop := startRecoverySmokeScheduler(t, cfg)
	replayID := waitRecoverySmokePeriod(t, media, rctx, nearID)
	startAt := engine.replayStartedAt(replayID)
	if startAt.IsZero() || startAt.Before(nearAt) {
		t.Fatalf("replay started before persisted release_at: %s", startAt)
	}
	lag := startAt.Sub(nearAt)
	queue, err = channel.QueueInspect("vms.scheduler.period_recording.delay")
	if err != nil || queue.Messages != 2 {
		t.Fatalf("earlier release was not behind the longer TTL: messages=%d err=%v", queue.Messages, err)
	}
	far, err := media.GetPeriodRecording(t.Context(), &mediapb.GetPeriodRecordingRequest{Context: rctx, PeriodRecordingId: farID})
	if err != nil || far.GetPeriodRecording().GetStatus() != mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_SCHEDULED {
		t.Fatalf("later item released early: %v", err)
	}
	system := systempb.NewVmsDatabaseSystemServiceClient(db)
	waitRecoverySmoke(t, "camera health snapshot", 10*time.Second, func(ctx context.Context) bool {
		result, err := system.GetSystemDeviceHealthSnapshots(ctx, &systempb.GetSystemDeviceHealthSnapshotsRequest{Context: rctx, Refs: []*systempb.SystemDeviceHealthSnapshotRef{{ResourceType: "camera", ResourceId: cameraID}}})
		return err == nil && len(result.GetItems()) == 1 && result.GetItems()[0].GetResourceId() == cameraID
	})
	stop()
	assertRecoverySmokeDownloads(t, engine, replayID)
	t.Logf("database recovery started the earlier request %s after release_at while both notifications remained queued; paged camera health snapshot persisted", lag)
}

func createRecoverySmokeCatalog(t *testing.T, catalog catalogpb.VmsDatabaseCatalogServiceClient, rctx *commonpb.RequestContext) (uint64, uint64) {
	t.Helper()
	suffix := uuid.New()
	dvr, err := catalog.CreateDvr(t.Context(), &catalogpb.CreateDvrRequest{
		Context: rctx, Name: "Scheduler smoke DVR", IpAddress: fmt.Sprintf("198.18.%d.%d", suffix[0], suffix[1]), Port: 37777,
		Manufacturer: "dahua", Username: "fixture", Password: "fixture",
		Status: commonpb.DvrStatus_DVR_STATUS_ACTIVE, MaxChannels: 16,
	})
	if err != nil || dvr.GetDvr().GetId() == 0 {
		t.Fatalf("create synthetic DVR metadata: %v", err)
	}
	dvrID := dvr.GetDvr().GetId()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := catalog.DeleteDvr(ctx, &catalogpb.DeleteDvrRequest{Context: rctx, DvrId: dvrID}); err != nil {
			t.Errorf("remove the synthetic DVR metadata: %v", err)
		}
	})
	camera, err := catalog.CreateCamera(t.Context(), &catalogpb.CreateCameraRequest{
		Context: rctx, DvrId: dvrID, Channel: 1, Name: "Scheduler smoke camera",
		StreamType: commonpb.StreamType_STREAM_TYPE_MAIN, Status: commonpb.CameraStatus_CAMERA_STATUS_ACTIVE, RecordingEnabled: true,
	})
	if err != nil || camera.GetCamera().GetId() == 0 {
		t.Fatalf("create synthetic camera metadata: %v", err)
	}
	return dvrID, camera.GetCamera().GetId()
}

func createRecoverySmokeSchedule(t *testing.T, media mediapb.VmsDatabaseMediaServiceClient, rctx *commonpb.RequestContext, dvrID, cameraID uint64, start time.Time) uint64 {
	t.Helper()
	created, err := media.CreateRecordingSchedule(t.Context(), &mediapb.CreateRecordingScheduleRequest{
		Context: rctx, DvrId: dvrID, CameraId: cameraID, ScheduleName: "Scheduler recovery smoke",
		Enabled: true, Status: "active", StartTime: start.Format("15:04:05"),
		EndTime: start.Add(5 * time.Minute).Format("15:04:05"), DaysOfWeek: []uint32{1, 2, 3, 4, 5, 6, 7},
	})
	if err != nil || created.GetRecordingSchedule().GetId() == 0 {
		t.Fatalf("create schedule: %v", err)
	}
	id := created.GetRecordingSchedule().GetId()
	result, err := media.UpdateRecordingScheduleRun(t.Context(), &mediapb.UpdateRecordingScheduleRunRequest{
		Context: rctx, ScheduleId: id, NextRunTime: timestamppb.New(start),
	})
	if err != nil || !result.GetUpdated() {
		t.Fatalf("seed due occurrence: %v", err)
	}
	return id
}

func createRecoverySmokePeriod(t *testing.T, media mediapb.VmsDatabaseMediaServiceClient, rctx *commonpb.RequestContext, dvrID, cameraID uint64, start, releaseAt time.Time) uint64 {
	t.Helper()
	reply, err := media.CreatePeriodRecording(t.Context(), &mediapb.CreatePeriodRecordingRequest{
		Context: rctx, DvrId: dvrID, CameraId: cameraID,
		StartTime: timestamppb.New(start), EndTime: timestamppb.New(start.Add(10 * time.Minute)),
		ReleaseAt: timestamppb.New(releaseAt),
	})
	if err != nil || reply.GetPeriodRecording().GetId() == 0 {
		t.Fatalf("create a period request: %v", err)
	}
	return reply.GetPeriodRecording().GetId()
}

func changeRecoverySmokePeriod(t *testing.T, media mediapb.VmsDatabaseMediaServiceClient, rctx *commonpb.RequestContext, id uint64, current mediapb.PeriodRecordingStatus, replay *uint64) {
	t.Helper()
	reply, err := media.UpdatePeriodRecordingStatus(t.Context(), &mediapb.UpdatePeriodRecordingStatusRequest{
		Context: rctx, PeriodRecordingId: id, Status: &current, ReplaySessionId: replay,
	})
	if err != nil || !reply.GetUpdated() {
		t.Fatalf("seed period request state %s: %v", current, err)
	}
}

func waitRecoverySmokePeriod(t *testing.T, media mediapb.VmsDatabaseMediaServiceClient, rctx *commonpb.RequestContext, id uint64) uint64 {
	t.Helper()
	var replayID uint64
	waitRecoverySmoke(t, fmt.Sprintf("period %d to finish", id), 20*time.Second, func(ctx context.Context) bool {
		reply, err := media.GetPeriodRecording(ctx, &mediapb.GetPeriodRecordingRequest{Context: rctx, PeriodRecordingId: id})
		item := reply.GetPeriodRecording()
		if err != nil || item.GetStatus() != mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_COMPLETED {
			return false
		}
		replayID = item.GetReplaySessionId()
		return replayID != 0
	})
	return replayID
}

func waitRecoverySmoke(t *testing.T, description string, timeout time.Duration, check func(context.Context) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	tick := time.NewTicker(150 * time.Millisecond)
	defer tick.Stop()
	for {
		if check(ctx) {
			return
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s", description)
		}
	}
}

func startRecoverySmokeScheduler(t *testing.T, cfg config.Config) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { result <- Run(ctx, cfg) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-result:
				if err != nil {
					t.Errorf("scheduler smoke runtime: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Error("scheduler smoke runtime did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func assertRecoverySmokeDownloads(t *testing.T, engine *recoverySmokeEngine, expectedIDs ...uint64) {
	t.Helper()
	_, calls := engine.calls()
	if len(calls) != len(expectedIDs) {
		t.Fatalf("unexpected replay start count: calls=%v expected=%v", calls, expectedIDs)
	}
	counts := make(map[uint64]int, len(calls))
	for _, id := range calls {
		counts[id]++
	}
	for _, id := range expectedIDs {
		if counts[id] != 1 {
			t.Fatalf("expected one start for replay %d, all calls=%v", id, calls)
		}
	}
}

func publishRecoverySmokeDeliveries(t *testing.T, rabbitURL string, id uint64) *amqp.Channel {
	t.Helper()
	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		t.Fatalf("connect to the isolated RabbitMQ: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	channel, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = channel.Close() })
	if err := channel.Confirm(false); err != nil {
		t.Fatal(err)
	}
	returned := channel.NotifyReturn(make(chan amqp.Return, 2))
	body, err := json.Marshal(map[string]any{
		"period_recording_id": id, "release_at": time.Now().UTC().Add(-time.Minute).Format(time.RFC3339),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for i := 0; i < 2; i++ {
		confirm, err := channel.PublishWithDeferredConfirmWithContext(ctx, "vms.jobs.release", "period_recording.release", true, false, amqp.Publishing{
			ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: body,
		})
		if err != nil {
			t.Fatal(err)
		}
		acked, err := confirm.WaitContext(ctx)
		if err != nil || !acked {
			t.Fatalf("confirm release notification: ack=%v err=%v", acked, err)
		}
	}
	select {
	case returnedMessage := <-returned:
		t.Fatalf("release notification was unroutable: %s", returnedMessage.ReplyText)
	default:
	}
	return channel
}
