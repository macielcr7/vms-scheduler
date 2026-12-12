package app

import (
	"context"
	"fmt"
	"strings"

	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
	"github.com/macielcr7/vms-scheduler/internal/config"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	leaseentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/lease/dvr_engine_lease"
	k8sendpointslice "github.com/macielcr7/vms-scheduler/internal/infra/discovery/k8s/endpointslice"
	singlediscovery "github.com/macielcr7/vms-scheduler/internal/infra/discovery/single"
	leasedvrgrpcdb "github.com/macielcr7/vms-scheduler/internal/infra/repository/lease/dvr_engine_lease/grpcdb"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	grpcpool "github.com/macielcr7/vms-scheduler/internal/infra/service/scheduler/engine/grpc/pool"
	enginerouter "github.com/macielcr7/vms-scheduler/internal/infra/service/scheduler/engine/router"
	systemconfig "github.com/macielcr7/vms-scheduler/internal/infra/service/shared/systemconfig"
)

func buildEnginePort(ctx context.Context, cfg config.Config, dbClient *grpcdbshared.Client) (enginerouter.EnginePort, routingservice.EngineDirectory, func() error, error) {
	picker, err := routingservice.NewEnginePicker(cfg.EngineRoutingHashVersion)
	if err != nil {
		return nil, nil, nil, err
	}
	leaseRepo := leasedvrgrpcdb.New(dbClient)
	pool := grpcpool.New(cfg.EngineGRPCDialTimeout, cfg.EngineGRPCIdleTTL, func(ctx context.Context) ([]leaseentity.OwnerCount, error) {
		return leaseRepo.CountActiveDvrLeasesByOwner(ctx, requestcontext.RequestContext{SourceService: "vms-scheduler"})
	})
	closeFn := pool.Close
	drainProvider := systemconfig.NewEngineDrainProvider(
		dbClient.System,
		cfg.EngineDrainingConfigCache,
		cfg.EngineDrainingEngineIDs,
		cfg.EngineDrainingPodNames,
	)
	newRouter := func(directory routingservice.EngineDirectory) *enginerouter.Router {
		router := enginerouter.New(directory, pool, leaseRepo, cfg.EngineRoutingRetryMax)
		router.Picker = picker
		return router
	}

	switch strings.ToLower(strings.TrimSpace(cfg.EngineRoutingMode)) {
	case "", "single":
		var directory routingservice.EngineDirectory = routingservice.WithDynamicDrainingTargets(
			singlediscovery.New(cfg.EngineGRPCAddr),
			drainProvider,
		)
		return newRouter(directory), directory, closeFn, nil
	case "kubernetes":
		discovery, err := k8sendpointslice.New(
			ctx,
			cfg.EngineNamespace,
			cfg.EngineHeadlessService,
			"grpc",
			cfg.EngineDiscoveryResync,
		)
		if err != nil {
			_ = closeFn()
			return nil, nil, nil, err
		}
		var directory routingservice.EngineDirectory = discovery
		directory = routingservice.WithDynamicDrainingTargets(directory, drainProvider)
		return newRouter(directory), directory, closeFn, nil
	default:
		_ = closeFn()
		return nil, nil, nil, fmt.Errorf("unknown ENGINE_ROUTING_MODE: %q", cfg.EngineRoutingMode)
	}
}
