package engine_rebalance

import (
	"context"
	"fmt"
	"slices"
	"strings"

	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	leaserepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/lease/dvr_engine_lease"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
)

const sourceService = "vms-scheduler"

type RunInput struct{}

type RunOutput struct {
	ReadyEngines   int
	ActiveLeases   int
	OrphanLeases   int
	Imbalanced     bool
	MaxSkew        int
	HotEngineID    string
	HotEngineLoad  int
	ColdEngineID   string
	ColdEngineLoad int
}

type RunEngineRebalanceAnalysis struct {
	Leases              leaserepo.Repository
	Directory           routingservice.EngineDirectory
	Alerts              systemrepo.AlertRepository
	MinimumActiveLeases int
	MinimumSkew         int
}

func (u RunEngineRebalanceAnalysis) Execute(ctx context.Context, input RunInput) (RunOutput, error) {
	if u.Leases == nil || u.Directory == nil {
		return RunOutput{}, fmt.Errorf("dependencies are required")
	}

	targets, err := u.Directory.ListReady(ctx)
	if err != nil {
		return RunOutput{}, err
	}
	if len(targets) < 2 {
		return RunOutput{ReadyEngines: len(targets)}, nil
	}

	rctx := baseRequestContext(ctx)
	counts, err := u.Leases.CountActiveDvrLeasesByOwner(ctx, rctx)
	if err != nil {
		return RunOutput{ReadyEngines: len(targets)}, err
	}

	loadByEngine := make(map[string]int, len(targets))
	readyEngineIDs := make([]string, 0, len(targets))
	for _, target := range targets {
		engineID := strings.TrimSpace(target.EngineID)
		if engineID == "" {
			continue
		}
		loadByEngine[engineID] = 0
		readyEngineIDs = append(readyEngineIDs, engineID)
	}
	slices.Sort(readyEngineIDs)

	output := RunOutput{ReadyEngines: len(readyEngineIDs)}
	for _, item := range counts {
		output.ActiveLeases += int(item.ActiveDvrCount)
		engineID := strings.TrimSpace(item.OwnerEngineID)
		if _, ok := loadByEngine[engineID]; ok {
			loadByEngine[engineID] += int(item.ActiveDvrCount)
			continue
		}
		output.OrphanLeases += int(item.ActiveDvrCount)
	}

	if output.ActiveLeases < normalizeMinimumActiveLeases(u.MinimumActiveLeases) {
		return output, nil
	}

	if len(readyEngineIDs) == 0 {
		return output, nil
	}

	hotEngineID := readyEngineIDs[0]
	coldEngineID := readyEngineIDs[0]
	hotLoad := loadByEngine[hotEngineID]
	coldLoad := loadByEngine[coldEngineID]
	for _, engineID := range readyEngineIDs[1:] {
		load := loadByEngine[engineID]
		if load > hotLoad {
			hotEngineID = engineID
			hotLoad = load
		}
		if load < coldLoad {
			coldEngineID = engineID
			coldLoad = load
		}
	}

	output.HotEngineID = hotEngineID
	output.HotEngineLoad = hotLoad
	output.ColdEngineID = coldEngineID
	output.ColdEngineLoad = coldLoad
	output.MaxSkew = hotLoad - coldLoad

	if output.MaxSkew < normalizeMinimumSkew(u.MinimumSkew) {
		return output, nil
	}

	output.Imbalanced = true
	u.emitAlert(ctx, output)
	return output, nil
}

func (u RunEngineRebalanceAnalysis) emitAlert(ctx context.Context, output RunOutput) {
	if u.Alerts == nil || !output.Imbalanced {
		return
	}

	message := fmt.Sprintf(
		"engine ownership is imbalanced: hottest=%s(%d) coldest=%s(%d) skew=%d ready_engines=%d active_leases=%d orphan_leases=%d",
		output.HotEngineID,
		output.HotEngineLoad,
		output.ColdEngineID,
		output.ColdEngineLoad,
		output.MaxSkew,
		output.ReadyEngines,
		output.ActiveLeases,
		output.OrphanLeases,
	)

	_ = u.Alerts.Upsert(ctx, baseRequestContext(ctx), systemrepo.UpsertAlertInput{
		AlertType:    "ENGINE_REBALANCE_RECOMMENDED",
		Severity:     systemrepo.AlertSeverityMedium,
		Title:        "Engine rebalance recommended",
		Message:      message,
		Source:       sourceService,
		ResourceType: "cluster",
		ResourceID:   1,
	})
}

func baseRequestContext(ctx context.Context) requestcontext.RequestContext {
	return requestcontext.RequestContext{
		CorrelationID: appshared.CorrelationIDFromContext(ctx),
		SourceService: sourceService,
	}
}

func normalizeMinimumActiveLeases(value int) int {
	if value <= 0 {
		return 8
	}
	return value
}

func normalizeMinimumSkew(value int) int {
	if value <= 0 {
		return 3
	}
	return value
}
