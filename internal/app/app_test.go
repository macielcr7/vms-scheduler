package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	usecaseconversionreconcile "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/conversion_reconcile"
	usecasedevicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/device_health_snapshot"
	usecaseenginerebalance "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/engine_rebalance"
	usecaseperiodrecording "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/period_recording"
	usecaseperiodrecordingenqueue "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/period_recording_enqueue"
	usecasecoverage "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/recording_coverage"
	usecaserunrecordingschedule "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/recording_schedule"
	usecaseretentioncleanup "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/retention_cleanup"
	"github.com/macielcr7/vms-scheduler/internal/config"
	cronruntime "github.com/macielcr7/vms-scheduler/internal/infra/job/cron"
	prometheusmetrics "github.com/macielcr7/vms-scheduler/internal/infra/metrics/prometheus"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	alertgrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/system/alert/grpcdb"
	"google.golang.org/grpc"
)

func TestRun_Shutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Run(ctx, config.Config{HTTPPort: 18091}); err != nil {
		t.Fatalf("Run() err=%v", err)
	}
}

type blockedShutdownComponent struct {
	started chan struct{}
	finish  chan struct{}
}

func (c blockedShutdownComponent) Name() string { return "blocked" }

func (c blockedShutdownComponent) Run(context.Context) error {
	close(c.started)
	<-c.finish
	return nil
}

func TestAppShutdownClosesWithinBudget(t *testing.T) {
	component := blockedShutdownComponent{started: make(chan struct{}), finish: make(chan struct{})}
	t.Cleanup(func() { close(component.finish) })
	app, err := New(config.Config{ShutdownTimeout: 25 * time.Millisecond}, slog.Default(), http.NewServeMux(), component)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()
	select {
	case <-component.started:
	case <-time.After(time.Second):
		t.Fatal("the component did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("app shutdown returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("app shutdown exceeded its budget")
	}
}

func TestNew_RequiresLoggerAndHandler(t *testing.T) {
	if _, err := New(config.Config{}, nil, http.NewServeMux()); err == nil {
		t.Fatalf("expected logger error")
	}
	if _, err := New(config.Config{}, slog.Default(), nil); err == nil {
		t.Fatalf("expected handler error")
	}
}

func TestShouldSkipObjectStorageCleanup(t *testing.T) {
	if shouldSkipObjectStorageCleanup(config.Config{MediaStorageDriver: "local"}) {
		t.Fatalf("expected local cleanup to remain enabled")
	}
	if shouldSkipObjectStorageCleanup(config.Config{
		MediaStorageDriver:          "s3",
		ObjectStorageCleanupEnabled: true,
	}) {
		t.Fatalf("expected enabled s3 cleanup to remain active")
	}
	if !shouldSkipObjectStorageCleanup(config.Config{MediaStorageDriver: "s3"}) {
		t.Fatalf("expected s3 cleanup to be skipped when feature flag is off")
	}
}

func testCronJobs(cfg config.Config, coverage usecasecoverage.RunRecordingCoverage, metrics *prometheusmetrics.Registry) []cronruntime.Job {
	return buildCronJobs(
		cfg,
		slog.Default(),
		usecaserunrecordingschedule.RunDueSchedules{},
		usecasedevicehealthsnapshot.RunDeviceHealthSnapshotCapture{},
		usecaseperiodrecordingenqueue.RunPendingPeriodRecordings{},
		usecaseperiodrecording.RunReleasedPeriodRecordings{},
		usecaseconversionreconcile.RunConversionReconcile{},
		usecaseretentioncleanup.RunRetentionCleanup{},
		usecaseenginerebalance.RunEngineRebalanceAnalysis{},
		coverage,
		metrics,
	)
}

func TestBuildCronJobs_ConfiguresRetentionCleanupToSkipOverlap(t *testing.T) {
	jobs := testCronJobs(config.Config{CleanupSchedule: "@every 1m"}, usecasecoverage.RunRecordingCoverage{}, nil)

	for _, job := range jobs {
		if job.Name != "retention-cleanup" {
			continue
		}
		if job.OverlapPolicy != cronruntime.OverlapPolicySkip {
			t.Fatalf("OverlapPolicy=%q want %q", job.OverlapPolicy, cronruntime.OverlapPolicySkip)
		}
		return
	}

	t.Fatalf("retention-cleanup job not found")
}

type coverageClient struct {
	systempb.VmsDatabaseSystemServiceClient
	requests []*systempb.ReconcileRecordingCoverageRequest
	deadline time.Time
	cancel   context.CancelFunc
}

func (c *coverageClient) ReconcileRecordingCoverage(ctx context.Context, req *systempb.ReconcileRecordingCoverageRequest, _ ...grpc.CallOption) (*systempb.ReconcileRecordingCoverageResponse, error) {
	c.requests = append(c.requests, req)
	c.deadline, _ = ctx.Deadline()
	if c.cancel != nil {
		c.cancel()
		return nil, ctx.Err()
	}
	return &systempb.ReconcileRecordingCoverageResponse{
		Checked: 9, Opened: 2, Resolved: 1, Deferred: 3, RecoveryRequested: 2, RecoveryDeferred: 1,
	}, nil
}

func TestRecordingCoverageCron(t *testing.T) {
	client := &coverageClient{}
	coverage := usecasecoverage.RunRecordingCoverage{
		Coverage:               alertgrpcdb.New(&grpcdbshared.Client{System: client}),
		BatchLimit:             999,
		GraceSeconds:           45,
		AutoRecoveryLimit:      4,
		AutoRecoveryMaxSeconds: 900,
		AutoRecoveryCameraIDs:  []uint64{17, 29},
	}
	cfg := config.Config{CoverageSchedule: "@every 2m", PeriodRecordingEnabled: true}
	for _, job := range testCronJobs(cfg, coverage, nil) {
		if job.Name == "recording-coverage" {
			t.Fatal("disabled coverage job registered")
		}
	}
	metrics, err := prometheusmetrics.New()
	if err != nil {
		t.Fatal(err)
	}
	cfg.CoverageEnabled = true
	var jobs []cronruntime.Job
	for _, job := range testCronJobs(cfg, coverage, metrics) {
		if job.Name == "recording-coverage" {
			jobs = append(jobs, job)
		}
	}
	if len(jobs) != 1 || jobs[0].Schedule != cfg.CoverageSchedule || jobs[0].OverlapPolicy != cronruntime.OverlapPolicySkip {
		t.Fatalf("unexpected coverage job registration %+v", jobs)
	}
	deadline := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(appshared.WithCorrelationID(t.Context(), "coverage-1"), deadline)
	defer cancel()
	if err := jobs[0].Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(client.requests) != 1 || !client.deadline.Equal(deadline) {
		t.Fatalf("requests=%d deadline=%v", len(client.requests), client.deadline)
	}
	in := client.requests[0]
	if in.Limit != 100 || in.GraceSeconds != 45 || in.AutoRecoveryLimit != 4 || in.AutoRecoveryMaxSeconds != 900 || len(in.AutoRecoveryCameraIds) != 2 || in.AutoRecoveryCameraIds[0] != 17 || in.AutoRecoveryCameraIds[1] != 29 || in.Context.GetSourceService() != "vms-scheduler" || in.Context.GetCorrelationId() != "coverage-1" {
		t.Fatalf("unexpected coverage request %v", in)
	}
	client.cancel = cancel
	for range 2 {
		if err := jobs[0].Run(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected canceled job, got %v", err)
		}
	}
	if len(client.requests) != 2 {
		t.Fatalf("canceled job sent extra requests: %d", len(client.requests))
	}
	w := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(w.Body.String(), `vms_scheduler_job_items_examined_total{job="recording-coverage"} 9`) {
		t.Fatal("unexpected count of checked occurrences")
	}
}

func TestRecordingCoverageAutoRecoveryRequiresPeriodRecording(t *testing.T) {
	client := &coverageClient{}
	coverage := usecasecoverage.RunRecordingCoverage{
		Coverage:               alertgrpcdb.New(&grpcdbshared.Client{System: client}),
		BatchLimit:             10,
		GraceSeconds:           120,
		AutoRecoveryLimit:      4,
		AutoRecoveryMaxSeconds: 900,
		AutoRecoveryCameraIDs:  []uint64{17},
	}
	jobs := testCronJobs(config.Config{CoverageEnabled: true, CoverageSchedule: "@every 1m", PeriodRecordingEnabled: false}, coverage, nil)
	for _, job := range jobs {
		if job.Name != "recording-coverage" {
			continue
		}
		if err := job.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(client.requests) != 1 {
			t.Fatalf("coverage requests=%d", len(client.requests))
		}
		request := client.requests[0]
		if request.AutoRecoveryLimit != 0 || request.AutoRecoveryMaxSeconds != 0 || len(request.AutoRecoveryCameraIds) != 0 {
			t.Fatalf("auto recovery sent while period recordings are disabled: %v", request)
		}
		return
	}
	t.Fatal("recording-coverage job not found")
}
