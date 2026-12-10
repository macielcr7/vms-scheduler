package app

import (
	"context"
	"log/slog"
	"net/http"
	"testing"

	usecaseconversionreconcile "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/conversion_reconcile"
	usecasedevicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/device_health_snapshot"
	usecaseenginerebalance "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/engine_rebalance"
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
		usecaseconversionreconcile.RunConversionReconcile{},
		usecaseretentioncleanup.RunRetentionCleanup{},
		usecaseenginerebalance.RunEngineRebalanceAnalysis{},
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
