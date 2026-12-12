package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"time"

	usecaseconversionreconcile "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/conversion_reconcile"
	usecasedevicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/device_health_snapshot"
	usecaseenginerebalance "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/engine_rebalance"
	usecaseperiodrecording "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/period_recording"
	usecaseperiodrecordingenqueue "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/period_recording_enqueue"
	usecaserunrecordingschedule "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/recording_schedule"
	usecaseretentioncleanup "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/retention_cleanup"
	"github.com/macielcr7/vms-scheduler/internal/config"
	cronruntime "github.com/macielcr7/vms-scheduler/internal/infra/job/cron"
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

func TestBuildCronJobs_ConfiguresRetentionCleanupToSkipOverlap(t *testing.T) {
	jobs := buildCronJobs(
		config.Config{CleanupSchedule: "@every 1m"},
		slog.Default(),
		usecaserunrecordingschedule.RunDueSchedules{},
		usecasedevicehealthsnapshot.RunDeviceHealthSnapshotCapture{},
		usecaseperiodrecordingenqueue.RunPendingPeriodRecordings{},
		usecaseperiodrecording.RunReleasedPeriodRecordings{},
		usecaseconversionreconcile.RunConversionReconcile{},
		usecaseretentioncleanup.RunRetentionCleanup{},
		usecaseenginerebalance.RunEngineRebalanceAnalysis{},
		nil,
	)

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
