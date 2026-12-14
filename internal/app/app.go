package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	periodrunpb "github.com/macielcr7/vms-proto-go/gen/database/period_run"
	schedulerunpb "github.com/macielcr7/vms-proto-go/gen/database/schedule_run"
	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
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
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
	"github.com/macielcr7/vms-scheduler/internal/infra/api/httpapi"
	localfs "github.com/macielcr7/vms-scheduler/internal/infra/filesystem/local"
	jobcoordination "github.com/macielcr7/vms-scheduler/internal/infra/job/coordination"
	cronruntime "github.com/macielcr7/vms-scheduler/internal/infra/job/cron"
	logshared "github.com/macielcr7/vms-scheduler/internal/infra/log/shared"
	"github.com/macielcr7/vms-scheduler/internal/infra/messaging/rabbitmq"
	prometheusmetrics "github.com/macielcr7/vms-scheduler/internal/infra/metrics/prometheus"
	leasedvrgrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/lease/dvr_engine_lease/grpcdb"
	schedulergrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/scheduler/grpcdb"
	periodrungrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/scheduler/period_run_grpcdb"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	alertgrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/system/alert/grpcdb"
	systemgrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/system/config/grpcdb"
	devicehealthsnapshotgrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/system/device_health_snapshot/grpcdb"
	dependencyshared "github.com/macielcr7/vms-scheduler/internal/infra/service/shared/dependency"
	s3store "github.com/macielcr7/vms-scheduler/internal/infra/storage/s3"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

type App struct {
	cfg        config.Config
	logger     *slog.Logger
	httpServer *http.Server
	components []appshared.RuntimeComponent
}

func New(cfg config.Config, logger *slog.Logger, handler http.Handler, components ...appshared.RuntimeComponent) (*App, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}
	if handler == nil {
		return nil, fmt.Errorf("handler is required")
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.HTTPPort),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	return &App{
		cfg:        cfg,
		logger:     logger,
		httpServer: srv,
		components: components,
	}, nil
}

func Run(ctx context.Context, cfg config.Config) error {
	select {
	case <-ctx.Done():
		return nil
	default:
	}

	logger := logshared.New(cfg.LogLevel)
	slog.SetDefault(logger)
	metricsRegistry, err := prometheusmetrics.New()
	if err != nil {
		return err
	}

	dbDial, err := grpcdbshared.Dial(ctx, cfg.DatabaseGRPCAddr, cfg.DatabaseGRPCDialTimeout)
	if err != nil {
		return err
	}
	defer func() { _ = dbDial.Conn.Close() }()

	rabbitConfig := rabbitmq.Config{
		URL:                 cfg.RabbitMQURL,
		ReconnectDelay:      cfg.RabbitMQReconnectDelay,
		DialTimeout:         cfg.RabbitMQDialTimeout,
		WriteTimeout:        cfg.RabbitMQWriteTimeout,
		PublishTimeout:      cfg.RabbitMQPublishTimeout,
		Heartbeat:           cfg.RabbitMQHeartbeat,
		DeliveryTimeout:     cfg.RabbitMQDeliveryTimeout,
		RetryDelay:          cfg.RabbitMQRetryDelay,
		MaxDeliveryAttempts: cfg.RabbitMQMaxDeliveryAttempts,
		Observer:            metricsRegistry,
	}
	publisher := rabbitmq.NewPublisher(rabbitConfig, logger)

	schedulesRepo := schedulergrpcdb.NewScheduleRepository(dbDial.Client)
	catalogRepo := schedulergrpcdb.NewCatalogRepository(dbDial.Client)
	mediaRepo := schedulergrpcdb.NewMediaRepository(dbDial.Client)
	periodRuns := periodrungrpcdb.New(periodrunpb.NewVmsDatabasePeriodRunServiceClient(dbDial.Conn))
	leaseRepo := leasedvrgrpcdb.New(dbDial.Client)
	systemRepo := systemgrpcdb.New(dbDial.Client)
	alertRepo := alertgrpcdb.New(dbDial.Client)
	deviceHealthSnapshotRepo := devicehealthsnapshotgrpcdb.New(dbDial.Client)
	enginePort, engineDir, closeEnginePort, err := buildEnginePort(ctx, cfg, dbDial.Client)
	if err != nil {
		return err
	}
	defer func() { _ = closeEnginePort() }()
	fileStore, readinessChecks, err := buildStorageRuntime(ctx, cfg)
	if err != nil {
		return err
	}

	runDueSchedules := usecaserunrecordingschedule.RunDueSchedules{
		Schedules:   schedulesRepo,
		Runs:        schedulergrpcdb.NewScheduleRunRepository(schedulerunpb.NewVmsDatabaseScheduleRunServiceClient(dbDial.Conn)),
		Catalog:     catalogRepo,
		Engine:      enginePort,
		Clock:       appshared.SystemClock{},
		BatchLimit:  cfg.JobBatchLimit,
		ItemTimeout: cfg.JobItemTimeout,
	}
	runReconcile := usecaseconversionreconcile.RunConversionReconcile{
		Media:       mediaRepo,
		System:      systemRepo,
		FileStore:   fileStore,
		Publisher:   publisher,
		Alerts:      alertRepo,
		BatchLimit:  cfg.JobBatchLimit,
		ItemTimeout: cfg.JobItemTimeout,
	}
	runDeviceHealthSnapshots := usecasedevicehealthsnapshot.RunDeviceHealthSnapshotCapture{
		Catalog:   catalogRepo,
		Snapshots: deviceHealthSnapshotRepo,
	}
	runCoverage := usecasecoverage.RunRecordingCoverage{
		Coverage: alertRepo, BatchLimit: cfg.JobBatchLimit, GraceSeconds: cfg.CoverageGraceSeconds,
		AutoRecoveryLimit: cfg.AutoRecoveryLimit, AutoRecoveryMaxSeconds: cfg.AutoRecoveryMaxSeconds,
		AutoRecoveryCameraIDs: cfg.AutoRecoveryCameraIDs,
	}
	runCleanup := usecaseretentioncleanup.RunRetentionCleanup{
		System:      systemRepo,
		Media:       mediaRepo,
		Alerts:      alertRepo,
		FileStore:   fileStore,
		BatchLimit:  cfg.JobBatchLimit,
		ItemTimeout: cfg.JobItemTimeout,
	}
	runEngineRebalance := usecaseenginerebalance.RunEngineRebalanceAnalysis{
		Leases:              leaseRepo,
		Directory:           engineDir,
		Alerts:              alertRepo,
		MinimumActiveLeases: cfg.RebalanceMinimumActiveLeases,
		MinimumSkew:         cfg.RebalanceMinimumSkew,
	}
	itemTimeout := cfg.JobItemTimeout
	if itemTimeout <= 0 {
		itemTimeout = cfg.JobTimeout
	}
	runPeriodRecordings := usecaseperiodrecording.RunReleasedPeriodRecordings{
		Catalog:          catalogRepo,
		Runs:             periodRuns,
		Engine:           enginePort,
		BatchLimit:       cfg.JobBatchLimit,
		ExecutionTimeout: itemTimeout,
	}
	runPendingPeriodRecordings := usecaseperiodrecordingenqueue.RunPendingPeriodRecordings{
		Media:       mediaRepo,
		Runs:        periodRuns,
		Publisher:   publisher,
		BatchLimit:  cfg.JobBatchLimit,
		ItemTimeout: cfg.JobItemTimeout,
	}

	engineDependency := buildEngineDependency(cfg, engineDir)
	readinessDeps := []appshared.DependencyChecker{
		dependencyshared.NewTCPChecker("vms-database", cfg.DatabaseGRPCAddr),
		engineDependency,
		publisher,
	}
	if len(readinessChecks) > 0 {
		readinessDeps = append(readinessDeps, readinessChecks...)
	}
	readiness := appshared.NewReadinessService(cfg.DepsTimeout, readinessDeps...)
	handler := otelhttp.NewHandler(httpapi.NewRouter(readiness, metricsRegistry.Handler()), "vms-scheduler-http")
	jobs := buildCronJobs(cfg, logger, runDueSchedules, runDeviceHealthSnapshots, runPendingPeriodRecordings, runPeriodRecordings, runReconcile, runCleanup, runEngineRebalance, runCoverage, metricsRegistry)
	jobRuntimes, err := buildJobRuntimes(cfg, logger, metricsRegistry, jobs)
	if err != nil {
		return err
	}
	components := make([]appshared.RuntimeComponent, 0, len(jobRuntimes)+2)
	components = append(components, publisher)
	if cfg.PeriodRecordingEnabled {
		components = append(components, rabbitmq.NewPeriodRecordingConsumer(rabbitConfig, logger, runPeriodRecordings))
	}
	components = append(components, jobRuntimes...)
	app, err := New(cfg, logger, handler, components...)
	if err != nil {
		return err
	}

	return app.Run(ctx)
}

func buildCronJobs(
	cfg config.Config,
	logger *slog.Logger,
	runDueSchedules usecaserunrecordingschedule.RunDueSchedules,
	runDeviceHealthSnapshots usecasedevicehealthsnapshot.RunDeviceHealthSnapshotCapture,
	runPendingPeriodRecordings usecaseperiodrecordingenqueue.RunPendingPeriodRecordings,
	runPeriodRecordings usecaseperiodrecording.RunReleasedPeriodRecordings,
	runReconcile usecaseconversionreconcile.RunConversionReconcile,
	runCleanup usecaseretentioncleanup.RunRetentionCleanup,
	runEngineRebalance usecaseenginerebalance.RunEngineRebalanceAnalysis,
	runCoverage usecasecoverage.RunRecordingCoverage,
	metrics *prometheusmetrics.Registry,
) []cronruntime.Job {
	if !cfg.PeriodRecordingEnabled {
		runCoverage.AutoRecoveryLimit = 0
		runCoverage.AutoRecoveryMaxSeconds = 0
		runCoverage.AutoRecoveryCameraIDs = nil
	}
	recordItems := func(job string, scanned int) {
		if metrics != nil {
			metrics.RecordJobItems(job, scanned)
		}
	}
	recordBacklog := func(queue string, seconds uint64, observed bool) {
		if metrics != nil && observed {
			capSeconds := uint64(math.MaxInt64 / int64(time.Second))
			metrics.SetQueueAge(queue, time.Duration(min(seconds, capSeconds))*time.Second)
		}
	}
	jobs := []cronruntime.Job{
		{
			Name:     "due-schedules",
			Schedule: cfg.DueScanSchedule,
			Run: func(jobCtx context.Context) error {
				output, err := runDueSchedules.Execute(jobCtx, usecaserunrecordingschedule.RunDueInput{})
				recordItems("due-schedules", output.Scanned)
				logger.Info("due schedules run finished",
					"scanned", output.Scanned,
					"started", output.Started,
					"initialized", output.Initialized,
					"skipped", output.Skipped,
					"failed", output.Failed,
				)
				return err
			},
		},
		{
			Name:          "device-health-snapshots",
			Schedule:      cfg.DeviceHealthSnapshotSchedule,
			OverlapPolicy: cronruntime.OverlapPolicySkip,
			Run: func(jobCtx context.Context) error {
				output, err := runDeviceHealthSnapshots.Execute(jobCtx, usecasedevicehealthsnapshot.RunInput{})
				recordItems("device-health-snapshots", output.DvrsScanned+output.CamerasScanned)
				logger.Info("device health snapshot capture finished",
					"dvrs_scanned", output.DvrsScanned,
					"cameras_scanned", output.CamerasScanned,
					"snapshots_sent", output.SnapshotsSent,
					"flushes", output.Flushes,
					"failed_resources", output.FailedResources,
				)
				return err
			},
		},
		{
			Name:          "period-recordings-enqueue",
			Schedule:      cfg.PeriodRecordingSchedule,
			OverlapPolicy: cronruntime.OverlapPolicySkip,
			Run: func(jobCtx context.Context) error {
				if !cfg.PeriodRecordingEnabled {
					logger.Info("period recordings enqueue skipped", "reason", "feature_flag_disabled")
					return nil
				}
				output, err := runPendingPeriodRecordings.Execute(jobCtx, usecaseperiodrecordingenqueue.RunInput{})
				recordItems("period-recordings-enqueue", output.Scanned)
				logger.Info("period recordings enqueue finished",
					"scanned", output.Scanned,
					"published", output.Published,
					"skipped", output.Skipped,
					"failed", output.Failed,
				)
				return err
			},
		},
		{
			Name:          "period-recordings-recovery",
			Schedule:      cfg.PeriodRecordingSchedule,
			OverlapPolicy: cronruntime.OverlapPolicySkip,
			Run: func(jobCtx context.Context) error {
				if !cfg.PeriodRecordingEnabled {
					return nil
				}
				output, err := runPeriodRecordings.Execute(jobCtx, usecaseperiodrecording.RunInput{})
				recordItems("period-recordings-recovery", output.Scanned)
				recordBacklog("period-recordings", output.OldestDueAgeSeconds, output.BacklogObserved)
				logger.Info("period recordings recovery finished",
					"scanned", output.Scanned,
					"started", output.Started,
					"skipped", output.Skipped,
					"failed", output.Failed,
				)
				return err
			},
		},
		{
			Name:     "reconcile-conversion",
			Schedule: cfg.ReconcileSchedule,
			Run: func(jobCtx context.Context) error {
				output, err := runReconcile.Execute(jobCtx, usecaseconversionreconcile.RunInput{})
				recordItems("reconcile-conversion", output.Scanned)
				recordBacklog("conversion", output.OldestBacklogAgeSeconds, output.BacklogObserved)
				logger.Info("conversion reconcile finished",
					"scanned", output.Scanned,
					"published", output.Published,
					"skipped", output.Skipped,
					"failed", output.Failed,
				)
				return err
			},
		},
		{
			Name:          "retention-cleanup",
			Schedule:      cfg.CleanupSchedule,
			OverlapPolicy: cronruntime.OverlapPolicySkip,
			Run: func(jobCtx context.Context) error {
				if shouldSkipObjectStorageCleanup(cfg) {
					logger.Info("retention cleanup skipped",
						"reason", "s3_cleanup_feature_flag_disabled",
						"media_storage_driver", cfg.MediaStorageDriver,
						"scheduler_object_storage_cleanup_enabled", cfg.ObjectStorageCleanupEnabled,
					)
					return nil
				}
				output, err := runCleanup.Execute(jobCtx, usecaseretentioncleanup.RunInput{})
				recordItems("retention-cleanup", output.Scanned)
				recordBacklog("retention", output.OldestBacklogAgeSeconds, output.BacklogObserved)
				logger.Info("retention cleanup finished",
					"auto_cleanup", output.AutoCleanup,
					"scanned", output.Scanned,
					"deleted", output.Deleted,
					"warnings", output.Warnings,
					"failed", output.Failed,
				)
				return err
			},
		},
		{
			Name:     "engine-rebalance-analysis",
			Schedule: cfg.RebalanceAnalysisSchedule,
			Run: func(jobCtx context.Context) error {
				output, err := runEngineRebalance.Execute(jobCtx, usecaseenginerebalance.RunInput{})
				recordItems("engine-rebalance-analysis", output.ActiveLeases)
				logger.Info("engine rebalance analysis finished",
					"ready_engines", output.ReadyEngines,
					"active_leases", output.ActiveLeases,
					"orphan_leases", output.OrphanLeases,
					"imbalanced", output.Imbalanced,
					"max_skew", output.MaxSkew,
					"hot_engine_id", output.HotEngineID,
					"hot_engine_load", output.HotEngineLoad,
					"cold_engine_id", output.ColdEngineID,
					"cold_engine_load", output.ColdEngineLoad,
				)
				return err
			},
		},
	}
	if cfg.CoverageEnabled {
		jobs = append(jobs, cronruntime.Job{
			Name:          "recording-coverage",
			Schedule:      cfg.CoverageSchedule,
			OverlapPolicy: cronruntime.OverlapPolicySkip,
			Run: func(jobCtx context.Context) error {
				output, err := runCoverage.Execute(jobCtx)
				if err != nil {
					return err
				}
				recordItems("recording-coverage", int(output.Checked))
				logger.Info("recording coverage reconciliation finished",
					"checked", output.Checked, "opened", output.Opened,
					"resolved", output.Resolved, "deferred", output.Deferred,
					"recovery_requested", output.RecoveryRequested,
					"recovery_deferred", output.RecoveryDeferred,
				)
				return nil
			},
		})
	}
	return jobs
}

func buildEngineDependency(cfg config.Config, directory routingservice.EngineDirectory) appshared.DependencyChecker {
	if directory == nil {
		return dependencyshared.NewTCPChecker("vms-engine", cfg.EngineGRPCAddr)
	}
	return dependencyshared.NewDirectoryChecker[routingservice.EngineTarget]("vms-engine", directory)
}

func buildJobRuntimes(cfg config.Config, logger *slog.Logger, observer *prometheusmetrics.Registry, jobs []cronruntime.Job) ([]appshared.RuntimeComponent, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	if observer != nil {
		now := time.Now()
		for _, job := range jobs {
			deadline, err := cronruntime.FirstCompletionDeadline(job.Schedule, now, cfg.JobTimeout)
			if err != nil {
				return nil, fmt.Errorf("job %s schedule: %w", job.Name, err)
			}
			observer.RegisterJob(job.Name, deadline)
		}
	}

	switch strings.ToLower(strings.TrimSpace(cfg.CoordinationMode)) {
	case "", "standalone":
		return []appshared.RuntimeComponent{
			jobcoordination.NewStandalone(
				logger,
				"all-jobs",
				cronruntime.NewRuntime(logger, cfg.JobTimeout, observer, jobs...),
				observer,
			),
		}, nil
	case "kubernetes-lease", "kubernetes_lease":
		election, err := jobcoordination.NewKubernetesLeaseElection(cfg, logger)
		if err != nil {
			return nil, err
		}
		return []appshared.RuntimeComponent{
			jobcoordination.NewLeader(
				logger,
				"all-jobs",
				cronruntime.NewRuntime(logger, cfg.JobTimeout, observer, jobs...),
				election,
				observer,
				cfg.LeaseRetryPeriod,
			),
		}, nil
	case "kubernetes-job-leases", "kubernetes_job_leases", "kubernetes-job-shards", "kubernetes_job_shards":
		components := make([]appshared.RuntimeComponent, 0, len(jobs))
		for _, job := range jobs {
			election, err := jobcoordination.NewKubernetesLeaseElectionForName(cfg, logger, jobcoordination.JobLeaseName(cfg.LeaseName, job.Name))
			if err != nil {
				return nil, err
			}
			components = append(components, jobcoordination.NewLeader(
				logger,
				job.Name,
				cronruntime.NewRuntime(logger, cfg.JobTimeout, observer, job),
				election,
				observer,
				cfg.LeaseRetryPeriod,
			))
		}
		return components, nil
	default:
		return nil, fmt.Errorf("unknown SCHEDULER_COORDINATION_MODE: %q", cfg.CoordinationMode)
	}
}

func buildStorageRuntime(ctx context.Context, cfg config.Config) (schedulersvc.FileStore, []appshared.DependencyChecker, error) {
	switch cfg.MediaStorageDriver {
	case "", "local":
		resolver := localfs.NewResolver(cfg.MediaBasePath)
		if err := resolver.EnsureBaseDir(); err != nil {
			return nil, nil, err
		}
		return localfs.NewStore(resolver), []appshared.DependencyChecker{
			dependencyshared.NewPathChecker("media", cfg.MediaBasePath),
		}, nil
	case "s3":
		store, err := s3store.New(ctx, s3store.Config{
			Bucket:         cfg.MediaBucket,
			Prefix:         cfg.MediaPrefix,
			Region:         cfg.AWSRegion,
			Endpoint:       cfg.AWSS3Endpoint,
			ForcePathStyle: cfg.AWSS3PathStyle,
		})
		if err != nil {
			return nil, nil, err
		}
		return store, nil, nil
	default:
		return nil, nil, fmt.Errorf("unsupported MEDIA_STORAGE_DRIVER: %q", cfg.MediaStorageDriver)
	}
}

func shouldSkipObjectStorageCleanup(cfg config.Config) bool {
	return cfg.MediaStorageDriver == "s3" && !cfg.ObjectStorageCleanupEnabled
}

func (a *App) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	count := len(a.components) + 1
	errCh := make(chan error, count)
	done := make(chan struct{}, count)

	go func() {
		defer func() { done <- struct{}{} }()
		if err := a.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}
	}()

	for _, component := range a.components {
		go func() {
			defer func() { done <- struct{}{} }()
			if err := component.Run(runCtx); err != nil {
				errCh <- fmt.Errorf("%s: %w", component.Name(), err)
			}
		}()
	}

	select {
	case <-runCtx.Done():
		return a.shutdown(done, count, nil)
	case err := <-errCh:
		cancel()
		return a.shutdown(done, count, err)
	}
}

func (a *App) shutdown(done <-chan struct{}, count int, runErr error) error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.cfg.ShutdownTimeout)
	defer cancel()

	shutdownErr := a.httpServer.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = a.httpServer.Close()
	}
	for range count {
		select {
		case <-done:
		case <-shutdownCtx.Done():
			return errors.Join(runErr, fmt.Errorf("scheduler drain: %w", shutdownCtx.Err()))
		}
	}
	return errors.Join(runErr, shutdownErr)
}
