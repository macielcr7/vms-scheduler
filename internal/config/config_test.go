package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("RABBITMQ_URL", "amqp://broker:5672/")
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

func TestLoadEngineGRPCIdleTTL(t *testing.T) {
	t.Setenv("RABBITMQ_URL", "amqp://broker:5672/")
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
	t.Setenv("RABBITMQ_URL", "amqp://broker:5672/")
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

func TestLoadRequiresRabbitMQURL(t *testing.T) {
	t.Setenv("RABBITMQ_URL", "  ")
	if _, err := Load(); err == nil {
		t.Fatal("Load() should reject an empty RABBITMQ_URL")
	}
}
