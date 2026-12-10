package systemconfig

import (
	"context"
	"strings"
	"sync"
	"time"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

const engineDrainingEngineIDsKey = "engine.rebalance.draining_engine_ids"
const engineDrainingPodNamesKey = "engine.rebalance.draining_pod_names"

type EngineDrainProvider struct {
	client            systempb.VmsDatabaseSystemServiceClient
	ttl               time.Duration
	fallbackEngineIDs []string
	fallbackPodNames  []string
	now               func() time.Time

	mu    sync.Mutex
	cache engineDrainCache
}

type engineDrainCache struct {
	engineIDs []string
	podNames  []string
	expiresAt time.Time
	ok        bool
}

func NewEngineDrainProvider(client systempb.VmsDatabaseSystemServiceClient, ttl time.Duration, fallbackEngineIDs []string, fallbackPodNames []string) *EngineDrainProvider {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &EngineDrainProvider{
		client:            client,
		ttl:               ttl,
		fallbackEngineIDs: normalizeList(fallbackEngineIDs),
		fallbackPodNames:  normalizeList(fallbackPodNames),
	}
}

func (p *EngineDrainProvider) DrainingTargets(ctx context.Context) ([]string, []string) {
	if p == nil {
		return nil, nil
	}

	now := time.Now
	if p.now != nil {
		now = p.now
	}
	current := now()

	p.mu.Lock()
	entry := p.cache
	if entry.ok && current.Before(entry.expiresAt) {
		engineIDs := append([]string(nil), entry.engineIDs...)
		podNames := append([]string(nil), entry.podNames...)
		p.mu.Unlock()
		return engineIDs, podNames
	}
	p.mu.Unlock()

	engineIDs, podNames := p.fetch(ctx)

	p.mu.Lock()
	p.cache = engineDrainCache{
		engineIDs: append([]string(nil), engineIDs...),
		podNames:  append([]string(nil), podNames...),
		expiresAt: current.Add(p.ttl),
		ok:        true,
	}
	p.mu.Unlock()

	return engineIDs, podNames
}

func (p *EngineDrainProvider) fetch(ctx context.Context) ([]string, []string) {
	engineIDs := append([]string(nil), p.fallbackEngineIDs...)
	podNames := append([]string(nil), p.fallbackPodNames...)
	if p.client == nil {
		return engineIDs, podNames
	}

	rctx := requestcontext.RequestContext{SourceService: "vms-scheduler"}
	engineResp, engineErr := p.client.GetSystemConfigValue(ctx, &systempb.GetSystemConfigValueRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		Key:     engineDrainingEngineIDsKey,
	})
	podResp, podErr := p.client.GetSystemConfigValue(ctx, &systempb.GetSystemConfigValueRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		Key:     engineDrainingPodNamesKey,
	})
	if engineErr != nil || podErr != nil {
		return engineIDs, podNames
	}

	engineIDs = mergeLists(engineIDs, normalizeCSV(engineResp.GetValue()))
	podNames = mergeLists(podNames, normalizeCSV(podResp.GetValue()))
	return engineIDs, podNames
}

func normalizeCSV(value string) []string {
	return normalizeList(strings.Split(strings.TrimSpace(value), ","))
}

func normalizeList(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		normalized := strings.ToLower(strings.TrimSpace(value))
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

func mergeLists(base []string, overlay []string) []string {
	if len(base) == 0 {
		return append([]string(nil), overlay...)
	}
	if len(overlay) == 0 {
		return append([]string(nil), base...)
	}
	out := append([]string(nil), base...)
	seen := make(map[string]struct{}, len(base)+len(overlay))
	for _, value := range out {
		seen[value] = struct{}{}
	}
	for _, value := range overlay {
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

var _ routingservice.DrainingTargetsProvider = (*EngineDrainProvider)(nil)
