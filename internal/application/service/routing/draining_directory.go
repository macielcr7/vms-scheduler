package routing

import (
	"context"
	"strings"
)

type drainingDirectory struct {
	inner     EngineDirectory
	engineIDs map[string]struct{}
	podNames  map[string]struct{}
}

type DrainingTargetsProvider interface {
	DrainingTargets(ctx context.Context) ([]string, []string)
}

func WithDrainingTargets(inner EngineDirectory, engineIDs, podNames []string) EngineDirectory {
	if inner == nil {
		return nil
	}
	directory := drainingDirectory{
		inner:     inner,
		engineIDs: normalizeRoutingSet(engineIDs),
		podNames:  normalizeRoutingSet(podNames),
	}
	if len(directory.engineIDs) == 0 && len(directory.podNames) == 0 {
		return inner
	}
	return directory
}

func WithDynamicDrainingTargets(inner EngineDirectory, provider DrainingTargetsProvider) EngineDirectory {
	if inner == nil || provider == nil {
		return inner
	}
	return dynamicDrainingDirectory{
		inner:    inner,
		provider: provider,
	}
}

type dynamicDrainingDirectory struct {
	inner    EngineDirectory
	provider DrainingTargetsProvider
}

func (d drainingDirectory) ListReady(ctx context.Context) ([]EngineTarget, error) {
	targets, err := d.inner.ListReady(ctx)
	if err != nil || len(targets) == 0 {
		return targets, err
	}
	return d.filterTargets(targets), nil
}

func (d drainingDirectory) isDraining(target EngineTarget) bool {
	if _, exists := d.engineIDs[normalizeRoutingValue(target.EngineID)]; exists {
		return true
	}
	if _, exists := d.podNames[normalizeRoutingValue(target.PodName)]; exists {
		return true
	}
	return false
}

func (d dynamicDrainingDirectory) ListReady(ctx context.Context) ([]EngineTarget, error) {
	targets, err := d.inner.ListReady(ctx)
	if err != nil || len(targets) == 0 {
		return targets, err
	}

	engineIDs, podNames := d.provider.DrainingTargets(ctx)
	filter := drainingDirectory{
		engineIDs: normalizeRoutingSet(engineIDs),
		podNames:  normalizeRoutingSet(podNames),
	}
	if len(filter.engineIDs) == 0 && len(filter.podNames) == 0 {
		return targets, nil
	}
	return filter.filterTargets(targets), nil
}

func (d drainingDirectory) filterTargets(targets []EngineTarget) []EngineTarget {
	filtered := make([]EngineTarget, 0, len(targets))
	for _, target := range targets {
		if d.isDraining(target) {
			continue
		}
		filtered = append(filtered, target)
	}
	if len(filtered) == 0 {
		return targets
	}
	return filtered
}

func normalizeRoutingSet(values []string) map[string]struct{} {
	if len(values) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(values))
	for _, value := range values {
		normalized := normalizeRoutingValue(value)
		if normalized == "" {
			continue
		}
		set[normalized] = struct{}{}
	}
	if len(set) == 0 {
		return nil
	}
	return set
}

func normalizeRoutingValue(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}
