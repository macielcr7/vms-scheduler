package config

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("ENGINE_DRAINING_ENGINE_IDS", "")
	t.Setenv("ENGINE_DRAINING_POD_NAMES", "")
	t.Setenv("ENGINE_DRAINING_CONFIG_CACHE_SECONDS", "")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() err=%v", err)
	}
	if cfg.DatabaseGRPCAddr == "" || cfg.EngineGRPCAddr == "" || cfg.MediaBasePath == "" {
		t.Fatalf("expected default grpc addrs")
	}
	if cfg.EngineRoutingMode == "" || cfg.EngineHeadlessService == "" || cfg.EngineNamespace == "" {
		t.Fatalf("expected engine routing defaults")
	}
	if len(cfg.EngineDrainingEngineIDs) != 0 || len(cfg.EngineDrainingPodNames) != 0 {
		t.Fatalf("expected no draining targets by default")
	}
	if cfg.EngineDrainingConfigCache != 30*time.Second {
		t.Fatalf("EngineDrainingConfigCache: got %v", cfg.EngineDrainingConfigCache)
	}
	if cfg.ObjectStorageCleanupEnabled {
		t.Fatalf("expected default ObjectStorageCleanupEnabled=false")
	}
	if cfg.DueScanSchedule == "" || cfg.ReconcileSchedule == "" || cfg.CleanupSchedule == "" || cfg.RebalanceAnalysisSchedule == "" {
		t.Fatalf("expected scheduler schedules")
	}
	if cfg.RebalanceMinimumActiveLeases <= 0 || cfg.RebalanceMinimumSkew <= 0 {
		t.Fatalf("expected rebalance thresholds")
	}
}

func TestLoadRecordingCoverage(t *testing.T) {
	t.Setenv("SCHEDULER_RECORDING_COVERAGE_ENABLED", "")
	t.Setenv("SCHEDULER_RECORDING_COVERAGE_SCHEDULE", "")
	t.Setenv("SCHEDULER_RECORDING_COVERAGE_GRACE_SECONDS", "")
	cfg, err := Load()
	if err != nil || !cfg.CoverageEnabled || cfg.CoverageSchedule != "@every 1m" || cfg.CoverageGraceSeconds != 120 {
		t.Fatalf("unexpected coverage defaults: %v %q %d %v", cfg.CoverageEnabled, cfg.CoverageSchedule, cfg.CoverageGraceSeconds, err)
	}
	t.Setenv("SCHEDULER_RECORDING_COVERAGE_ENABLED", "false")
	t.Setenv("SCHEDULER_RECORDING_COVERAGE_SCHEDULE", "@every 2m")
	for value, want := range map[string]uint32{"-1": 30, "0": 30, "45": 45, "3601": 3600, "invalid": 120} {
		t.Setenv("SCHEDULER_RECORDING_COVERAGE_GRACE_SECONDS", value)
		cfg, err := Load()
		if err != nil || cfg.CoverageEnabled || cfg.CoverageSchedule != "@every 2m" || cfg.CoverageGraceSeconds != want {
			t.Fatalf("coverage configuration %q: %v %q %d %v", value, cfg.CoverageEnabled, cfg.CoverageSchedule, cfg.CoverageGraceSeconds, err)
		}
	}
}

func TestLoadRecordingAutoRecoveryDefaultsAndFilters(t *testing.T) {
	for _, key := range []string{
		"SCHEDULER_RECORDING_AUTO_RECOVERY_LIMIT",
		"SCHEDULER_RECORDING_AUTO_RECOVERY_MAX_SECONDS",
		"SCHEDULER_RECORDING_AUTO_RECOVERY_CAMERA_IDS",
	} {
		t.Setenv(key, "")
	}
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AutoRecoveryLimit != 0 || cfg.AutoRecoveryMaxSeconds != 900 || len(cfg.AutoRecoveryCameraIDs) != 0 {
		t.Fatalf("unexpected default auto recovery config: limit=%d max=%d cameraIDs=%v", cfg.AutoRecoveryLimit, cfg.AutoRecoveryMaxSeconds, cfg.AutoRecoveryCameraIDs)
	}

	t.Setenv("SCHEDULER_RECORDING_AUTO_RECOVERY_LIMIT", "4")
	t.Setenv("SCHEDULER_RECORDING_AUTO_RECOVERY_MAX_SECONDS", "1200")
	t.Setenv("SCHEDULER_RECORDING_AUTO_RECOVERY_CAMERA_IDS", "17, 29,17")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AutoRecoveryLimit != 4 || cfg.AutoRecoveryMaxSeconds != 1200 || len(cfg.AutoRecoveryCameraIDs) != 2 || cfg.AutoRecoveryCameraIDs[0] != 17 || cfg.AutoRecoveryCameraIDs[1] != 29 {
		t.Fatalf("unexpected configured auto recovery: limit=%d max=%d cameraIDs=%v", cfg.AutoRecoveryLimit, cfg.AutoRecoveryMaxSeconds, cfg.AutoRecoveryCameraIDs)
	}
	// A zero max duration is valid when the feature is disabled and stays disabled.
	t.Setenv("SCHEDULER_RECORDING_AUTO_RECOVERY_LIMIT", "0")
	t.Setenv("SCHEDULER_RECORDING_AUTO_RECOVERY_MAX_SECONDS", "0")
	if cfg, err = Load(); err != nil || cfg.AutoRecoveryLimit != 0 || cfg.AutoRecoveryMaxSeconds != 0 {
		t.Fatalf("disabled auto recovery config: %+v err=%v", cfg, err)
	}
}

func TestLoadRecordingAutoRecoveryRejectsUnsafeConfiguration(t *testing.T) {
	for _, key := range []string{
		"SCHEDULER_RECORDING_AUTO_RECOVERY_LIMIT",
		"SCHEDULER_RECORDING_AUTO_RECOVERY_MAX_SECONDS",
		"SCHEDULER_RECORDING_AUTO_RECOVERY_CAMERA_IDS",
	} {
		t.Setenv(key, "")
	}
	cases := []struct{ name, limit, seconds, cameraIDs string }{
		{name: "invalid limit", limit: "17", seconds: "900"},
		{name: "malformed limit", limit: "all", seconds: "900"},
		{name: "enabled without duration", limit: "1", seconds: "0"},
		{name: "duration too large", limit: "0", seconds: "3601"},
		{name: "zero camera", limit: "0", seconds: "900", cameraIDs: "1,0"},
		{name: "malformed camera", limit: "0", seconds: "900", cameraIDs: "1,x"},
		{name: "empty camera filter item", limit: "1", seconds: "900", cameraIDs: "17,,29"},
		{name: "comma-only camera filter", limit: "1", seconds: "900", cameraIDs: ",,"},
	}
	tooMany := make([]string, 257)
	for i := range tooMany {
		tooMany[i] = fmt.Sprint(i + 1)
	}
	cases = append(cases, struct{ name, limit, seconds, cameraIDs string }{
		name: "too many camera IDs", limit: "0", seconds: "900", cameraIDs: strings.Join(tooMany, ","),
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SCHEDULER_RECORDING_AUTO_RECOVERY_LIMIT", tc.limit)
			t.Setenv("SCHEDULER_RECORDING_AUTO_RECOVERY_MAX_SECONDS", tc.seconds)
			t.Setenv("SCHEDULER_RECORDING_AUTO_RECOVERY_CAMERA_IDS", tc.cameraIDs)
			if _, err := Load(); err == nil {
				t.Fatal("Load() accepted unsafe auto recovery configuration")
			}
		})
	}
}

func TestLoadEngineGRPCIdleTTL(t *testing.T) {
	t.Setenv("ENGINE_GRPC_IDLE_TTL", "37s")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.EngineGRPCIdleTTL != 37*time.Second {
		t.Fatalf("idle TTL = %v", cfg.EngineGRPCIdleTTL)
	}
}

func TestLoadDrainLists(t *testing.T) {
	t.Setenv("ENGINE_DRAINING_ENGINE_IDS", "engine-a, ENGINE-b, engine-a")
	t.Setenv("ENGINE_DRAINING_POD_NAMES", "pod-a, POD-b")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() err=%v", err)
	}
	if got, want := len(cfg.EngineDrainingEngineIDs), 2; got != want {
		t.Fatalf("EngineDrainingEngineIDs len=%d want=%d", got, want)
	}
	if cfg.EngineDrainingEngineIDs[0] != "engine-a" || cfg.EngineDrainingEngineIDs[1] != "engine-b" {
		t.Fatalf("unexpected EngineDrainingEngineIDs=%v", cfg.EngineDrainingEngineIDs)
	}
	if got, want := len(cfg.EngineDrainingPodNames), 2; got != want {
		t.Fatalf("EngineDrainingPodNames len=%d want=%d", got, want)
	}
	if cfg.EngineDrainingPodNames[0] != "pod-a" || cfg.EngineDrainingPodNames[1] != "pod-b" {
		t.Fatalf("unexpected EngineDrainingPodNames=%v", cfg.EngineDrainingPodNames)
	}
}
