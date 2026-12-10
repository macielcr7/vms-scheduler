package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	usecaseconversionreconcile "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/conversion_reconcile"
	usecasedevicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/device_health_snapshot"
	usecaseenginerebalance "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/engine_rebalance"
	usecaseperiodrecording "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/period_recording"
	usecaseperiodrecordingenqueue "github.com/macielcr7/vms-scheduler/internal/application/usecase/scheduler/period_recording_enqueue"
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
	idempotencygrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/idempotency/key/grpcdb"
	leasedvrgrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/lease/dvr_engine_lease/grpcdb"
	schedulergrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/scheduler/grpcdb"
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

	publisher := rabbitmq.NewPublisher(rabbitmq.Config{
		URL:            cfg.RabbitMQURL,
		ReconnectDelay: cfg.RabbitMQReconnectDelay,
		Observer:       metricsRegistry,
	}, logger)

	schedulesRepo := schedulergrpcdb.NewScheduleRepository(dbDial.Client)
	catalogRepo := schedulergrpcdb.NewCatalogRepository(dbDial.Client)
	mediaRepo := schedulergrpcdb.NewMediaRepository(dbDial.Client)
	leaseRepo := leasedvrgrpcdb.New(dbDial.Client)
	idempotencyRepo := idempotencygrpcdb.New(dbDial.Client)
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
		Schedules:             schedulesRepo,
		Catalog:               catalogRepo,
		Media:                 mediaRepo,
		Engine:                enginePort,
		Idempotency:           idempotencyRepo,
		ReleaseRecoveries:     usecaserunrecordingschedule.NewMemoryReleaseRecoveryStore(),
		Clock:                 appshared.SystemClock{},
		BatchLimit:            cfg.JobBatchLimit,
		IdempotencyTTLSeconds: cfg.ScheduleIdempotencyTTLSeconds,
	}
	runReconcile := usecaseconversionreconcile.RunConversionReconcile{
		Media:                 mediaRepo,
		System:                systemRepo,
		FileStore:             fileStore,
		Publisher:             publisher,
		Idempotency:           idempotencyRepo,
		Alerts:                alertRepo,
		Clock:                 appshared.SystemClock{},
		BatchLimit:            cfg.JobBatchLimit,
		IdempotencyTTLSeconds: cfg.ReconcileIdempotencyTTLSeconds,
	}
	runDeviceHealthSnapshots := usecasedevicehealthsnapshot.RunDeviceHealthSnapshotCapture{
		Catalog:   catalogRepo,
		Snapshots: deviceHealthSnapshotRepo,
	}
	runCleanup := usecaseretentioncleanup.RunRetentionCleanup{
		System:     systemRepo,
		Media:      mediaRepo,
		Alerts:     alertRepo,
		FileStore:  fileStore,
		Clock:      appshared.SystemClock{},
		BatchLimit: cfg.JobBatchLimit,
	}
	runEngineRebalance := usecaseenginerebalance.RunEngineRebalanceAnalysis{
		Leases:              leaseRepo,
		Directory:           engineDir,
		Alerts:              alertRepo,
		MinimumActiveLeases: cfg.RebalanceMinimumActiveLeases,
		MinimumSkew:         cfg.RebalanceMinimumSkew,
	}
	runPeriodRecordings := usecaseperiodrecording.RunReleasedPeriodRecordings{
		Catalog:               catalogRepo,
		Media:                 mediaRepo,
		Engine:                enginePort,
		Idempotency:           idempotencyRepo,
		Clock:                 appshared.SystemClock{},
		BatchLimit:            cfg.JobBatchLimit,
		IdempotencyTTLSeconds: cfg.PeriodRecordingTTLSeconds,
	}
	runPendingPeriodRecordings := usecaseperiodrecordingenqueue.RunPendingPeriodRecordings{
		Media:                 mediaRepo,
		Publisher:             publisher,
		Idempotency:           idempotencyRepo,
		Clock:                 appshared.SystemClock{},
		BatchLimit:            cfg.JobBatchLimit,
		IdempotencyTTLSeconds: cfg.PeriodRecordingTTLSeconds,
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
	jobs := buildCronJobs(cfg, logger, runDueSchedules, runDeviceHealthSnapshots, runPendingPeriodRecordings, runReconcile, runCleanup, runEngineRebalance)
	jobRuntimes, err := buildJobRuntimes(cfg, logger, metricsRegistry, jobs)
	if err != nil {
		return err
	}
	components := make([]appshared.RuntimeComponent, 0, len(jobRuntimes)+2)
	components = append(components, publisher)
	if cfg.PeriodRecordingEnabled {
		components = append(components, rabbitmq.NewPeriodRecordingConsumer(rabbitmq.Config{
			URL:            cfg.RabbitMQURL,
			ReconnectDelay: cfg.RabbitMQReconnectDelay,
			Observer:       metricsRegistry,
		}, logger, periodRecordingConsumerRunner{usecase: runPeriodRecordings}))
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
	runReconcile usecaseconversionreconcile.RunConversionReconcile,
	runCleanup usecaseretentioncleanup.RunRetentionCleanup,
	runEngineRebalance usecaseenginerebalance.RunEngineRebalanceAnalysis,
) []cronruntime.Job {
	return []cronruntime.Job{
		{
			Name:     "due-schedules",
			Schedule: cfg.DueScanSchedule,
			Run: func(jobCtx context.Context) error {
				output, err := runDueSchedules.Execute(jobCtx, usecaserunrecordingschedule.RunDueInput{})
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
			Name:     "reconcile-conversion",
			Schedule: cfg.ReconcileSchedule,
			Run: func(jobCtx context.Context) error {
				output, err := runReconcile.Execute(jobCtx, usecaseconversionreconcile.RunInput{})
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
}

type periodRecordingConsumerRunner struct {
	usecase usecaseperiodrecording.RunReleasedPeriodRecordings
}

func (r periodRecordingConsumerRunner) Execute(ctx context.Context, now time.Time) error {
	_, err := r.usecase.Execute(ctx, usecaseperiodrecording.RunInput{Now: now})
	return err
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

	errCh := make(chan error, len(a.components)+1)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := a.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}
	}()

	for _, component := range a.components {
		component := component
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := component.Run(runCtx); err != nil {
				errCh <- fmt.Errorf("%s: %w", component.Name(), err)
			}
		}()
	}

	select {
	case <-runCtx.Done():
		return a.shutdown(&wg, nil)
	case err := <-errCh:
		cancel()
		return a.shutdown(&wg, err)
	}
}

func (a *App) shutdown(wg *sync.WaitGroup, runErr error) error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.cfg.ShutdownTimeout)
	defer cancel()

	shutdownErr := a.httpServer.Shutdown(shutdownCtx)
	wg.Wait()

	if runErr != nil {
		return runErr
	}
	if shutdownErr != nil && !errors.Is(shutdownErr, http.ErrServerClosed) && !errors.Is(shutdownErr, context.Canceled) {
		return shutdownErr
	}
	return nil
}
