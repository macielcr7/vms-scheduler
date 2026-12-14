package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

type Config struct {
	HTTPPort int
	LogLevel string

	PodName      string
	PodNamespace string

	DatabaseGRPCAddr            string
	DatabaseGRPCDialTimeout     time.Duration
	EngineGRPCAddr              string
	EngineGRPCDialTimeout       time.Duration
	EngineGRPCIdleTTL           time.Duration
	EngineRoutingMode           string
	EngineRoutingHashVersion    string
	EngineDrainingEngineIDs     []string
	EngineDrainingPodNames      []string
	EngineDrainingConfigCache   time.Duration
	EngineHeadlessService       string
	EngineNamespace             string
	EngineDiscoveryResync       time.Duration
	EngineRoutingRetryMax       int
	ObjectStorageCleanupEnabled bool
	RabbitMQURL                 string
	RabbitMQReconnectDelay      time.Duration
	RabbitMQDialTimeout         time.Duration
	RabbitMQWriteTimeout        time.Duration
	RabbitMQPublishTimeout      time.Duration
	RabbitMQHeartbeat           time.Duration
	RabbitMQDeliveryTimeout     time.Duration
	RabbitMQRetryDelay          time.Duration
	RabbitMQMaxDeliveryAttempts int
	MediaStorageDriver          string
	MediaBasePath               string
	MediaBucket                 string
	MediaPrefix                 string
	AWSRegion                   string
	AWSS3Endpoint               string
	AWSS3PathStyle              bool

	DepsTimeout                  time.Duration
	ShutdownTimeout              time.Duration
	JobTimeout                   time.Duration
	JobItemTimeout               time.Duration
	DueScanSchedule              string
	DeviceHealthSnapshotSchedule string
	ReconcileSchedule            string
	PeriodRecordingEnabled       bool
	PeriodRecordingSchedule      string
	CoverageEnabled              bool
	CoverageSchedule             string
	CoverageGraceSeconds         uint32
	AutoRecoveryLimit            uint32
	AutoRecoveryMaxSeconds       uint32
	AutoRecoveryCameraIDs        []uint64
	CleanupSchedule              string
	RebalanceAnalysisSchedule    string
	CoordinationMode             string
	LeaseName                    string
	LeaseDuration                time.Duration
	LeaseRenewDeadline           time.Duration
	LeaseRetryPeriod             time.Duration
	JobBatchLimit                uint32
	RebalanceMinimumActiveLeases int
	RebalanceMinimumSkew         int
}

func Load() (Config, error) {
	autoRecoveryLimit, autoRecoveryMaxSeconds, autoRecoveryCameraIDs, err := loadRecordingAutoRecoveryConfig()
	if err != nil {
		return Config{}, err
	}

	return Config{
		HTTPPort:                     envInt("PORT", 8091),
		LogLevel:                     envString("LOG_LEVEL", "info"),
		PodName:                      envString("POD_NAME", ""),
		PodNamespace:                 envString("POD_NAMESPACE", "default"),
		DatabaseGRPCAddr:             envString("DATABASE_GRPC_ADDR", "vms-database:50051"),
		DatabaseGRPCDialTimeout:      envDuration("DATABASE_GRPC_DIAL_TIMEOUT", 5*time.Second),
		EngineGRPCAddr:               envString("ENGINE_GRPC_ADDR", "vms-engine:50052"),
		EngineGRPCDialTimeout:        envDuration("ENGINE_GRPC_DIAL_TIMEOUT", 5*time.Second),
		EngineGRPCIdleTTL:            envDuration("ENGINE_GRPC_IDLE_TTL", 2*time.Minute),
		EngineRoutingMode:            envString("ENGINE_ROUTING_MODE", "single"),
		EngineRoutingHashVersion:     envString("ENGINE_ROUTING_HASH_VERSION", "fnv1a-v1"),
		EngineDrainingEngineIDs:      envList("ENGINE_DRAINING_ENGINE_IDS"),
		EngineDrainingPodNames:       envList("ENGINE_DRAINING_POD_NAMES"),
		EngineDrainingConfigCache:    envDuration("ENGINE_DRAINING_CONFIG_CACHE_SECONDS", 30*time.Second),
		EngineHeadlessService:        envString("ENGINE_HEADLESS_SERVICE", "vms-engine-headless"),
		EngineNamespace:              envString("ENGINE_NAMESPACE", envString("POD_NAMESPACE", "default")),
		EngineDiscoveryResync:        envDuration("ENGINE_DISCOVERY_RESYNC_SECONDS", 1800*time.Second),
		EngineRoutingRetryMax:        envInt("ENGINE_ROUTING_RETRY_MAX", 1),
		ObjectStorageCleanupEnabled:  envBool("SCHEDULER_OBJECT_STORAGE_CLEANUP_ENABLED", false),
		RabbitMQURL:                  envString("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/"),
		RabbitMQReconnectDelay:       envDuration("RABBITMQ_RECONNECT_DELAY", 2*time.Second),
		RabbitMQDialTimeout:          envDuration("RABBITMQ_DIAL_TIMEOUT", 5*time.Second),
		RabbitMQWriteTimeout:         envDuration("RABBITMQ_WRITE_TIMEOUT", 5*time.Second),
		RabbitMQPublishTimeout:       envDuration("RABBITMQ_PUBLISH_TIMEOUT", 5*time.Second),
		RabbitMQHeartbeat:            envDuration("RABBITMQ_HEARTBEAT", 10*time.Second),
		RabbitMQDeliveryTimeout:      envDuration("RABBITMQ_DELIVERY_TIMEOUT", 30*time.Second),
		RabbitMQRetryDelay:           envDuration("RABBITMQ_RETRY_DELAY", time.Second),
		RabbitMQMaxDeliveryAttempts:  envInt("RABBITMQ_MAX_DELIVERY_ATTEMPTS", 3),
		MediaStorageDriver:           envString("MEDIA_STORAGE_DRIVER", "local"),
		MediaBasePath:                envString("MEDIA_BASE_PATH", "/data/media"),
		MediaBucket:                  envString("MEDIA_BUCKET", ""),
		MediaPrefix:                  envString("MEDIA_PREFIX", ""),
		AWSRegion:                    envString("AWS_REGION", ""),
		AWSS3Endpoint:                envString("AWS_S3_ENDPOINT", ""),
		AWSS3PathStyle:               envBool("AWS_S3_FORCE_PATH_STYLE", false),
		DepsTimeout:                  envDuration("DEPS_TIMEOUT", 250*time.Millisecond),
		ShutdownTimeout:              envDuration("SHUTDOWN_TIMEOUT", 10*time.Second),
		JobTimeout:                   envDuration("JOB_TIMEOUT", 30*time.Second),
		JobItemTimeout:               envDuration("SCHEDULER_JOB_ITEM_TIMEOUT", 10*time.Second),
		DueScanSchedule:              envString("SCHEDULER_DUE_SCAN_SCHEDULE", "@every 30s"),
		DeviceHealthSnapshotSchedule: envString("SCHEDULER_DEVICE_HEALTH_SNAPSHOT_SCHEDULE", "@every 5m"),
		ReconcileSchedule:            envString("SCHEDULER_RECONCILE_SCHEDULE", "@every 5m"),
		PeriodRecordingEnabled:       envBool("SCHEDULER_PERIOD_RECORDING_ENABLED", true),
		PeriodRecordingSchedule:      envString("SCHEDULER_PERIOD_RECORDING_SCHEDULE", "@every 30s"),
		CoverageEnabled:              envBool("SCHEDULER_RECORDING_COVERAGE_ENABLED", true),
		CoverageSchedule:             envString("SCHEDULER_RECORDING_COVERAGE_SCHEDULE", "@every 1m"),
		CoverageGraceSeconds:         uint32(min(3600, max(30, envInt("SCHEDULER_RECORDING_COVERAGE_GRACE_SECONDS", 120)))),
		AutoRecoveryLimit:            autoRecoveryLimit,
		AutoRecoveryMaxSeconds:       autoRecoveryMaxSeconds,
		AutoRecoveryCameraIDs:        autoRecoveryCameraIDs,
		CleanupSchedule:              envString("SCHEDULER_CLEANUP_SCHEDULE", "0 0 2 * * *"),
		RebalanceAnalysisSchedule:    envString("SCHEDULER_REBALANCE_ANALYSIS_SCHEDULE", "@every 2m"),
		CoordinationMode:             envString("SCHEDULER_COORDINATION_MODE", "standalone"),
		LeaseName:                    envString("SCHEDULER_LEASE_NAME", "vms-scheduler-jobs"),
		LeaseDuration:                envDuration("SCHEDULER_LEASE_DURATION", 15*time.Second),
		LeaseRenewDeadline:           envDuration("SCHEDULER_LEASE_RENEW_DEADLINE", 10*time.Second),
		LeaseRetryPeriod:             envDuration("SCHEDULER_LEASE_RETRY_PERIOD", 2*time.Second),
		JobBatchLimit:                schedulersvc.NormalizeBatchLimit(envUint("SCHEDULER_JOB_BATCH_LIMIT", 100)),
		RebalanceMinimumActiveLeases: envInt("SCHEDULER_REBALANCE_MIN_ACTIVE_LEASES", 8),
		RebalanceMinimumSkew:         envInt("SCHEDULER_REBALANCE_MIN_SKEW", 3),
	}, nil
}

func loadRecordingAutoRecoveryConfig() (uint32, uint32, []uint64, error) {
	limit, err := envUintStrict("SCHEDULER_RECORDING_AUTO_RECOVERY_LIMIT", 0)
	if err != nil {
		return 0, 0, nil, err
	}

	maxSeconds, err := envUintStrict("SCHEDULER_RECORDING_AUTO_RECOVERY_MAX_SECONDS", 900)
	if err != nil {
		return 0, 0, nil, err
	}

	cameraIDs, err := envUint64ListStrict("SCHEDULER_RECORDING_AUTO_RECOVERY_CAMERA_IDS")
	if err != nil {
		return 0, 0, nil, err
	}
	options := systemrepo.RecordingCoverageRecoveryOptions{Limit: limit, MaxSeconds: maxSeconds, CameraIDs: cameraIDs}
	if err := options.Validate(); err != nil {
		return 0, 0, nil, fmt.Errorf("invalid recording auto recovery configuration: %w", err)
	}
	return limit, maxSeconds, cameraIDs, nil
}

func envUintStrict(key string, def uint32) (uint32, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	i, err := strconv.ParseUint(v, 10, 32)
	if err != nil {
		return 0, errors.New(key + " must be an unsigned integer")
	}
	return uint32(i), nil
}

func envUint64ListStrict(key string) ([]uint64, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return nil, nil
	}
	ids := make([]uint64, 0)
	seen := make(map[uint64]struct{})
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, errors.New(key + " must not contain empty IDs")
		}
		id, err := strconv.ParseUint(part, 10, 64)
		if err != nil || id == 0 {
			return nil, errors.New(key + " must contain only positive integer IDs")
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return ids, nil
}

func envString(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return strings.TrimSpace(v)
}

func envInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return i
}

func envUint(key string, def uint32) uint32 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	i, err := strconv.ParseUint(v, 10, 32)
	if err != nil {
		return def
	}
	return uint32(i)
}

func envDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func envBool(key string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	switch v {
	case "1", "true", "TRUE", "yes", "YES", "y", "Y":
		return true
	case "0", "false", "FALSE", "no", "NO", "n", "N":
		return false
	default:
		return def
	}
}

func envList(key string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		normalized := strings.ToLower(strings.TrimSpace(part))
		if normalized == "" {
			continue
		}
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, normalized)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
