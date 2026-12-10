package routing

import (
	"context"
	"testing"
)

type drainingDirectoryStub struct {
	targets []EngineTarget
}

type drainingProviderStub struct {
	engineIDs []string
	podNames  []string
}

func (d drainingDirectoryStub) ListReady(context.Context) ([]EngineTarget, error) {
	out := make([]EngineTarget, len(d.targets))
	copy(out, d.targets)
	return out, nil
}

func (d drainingProviderStub) DrainingTargets(context.Context) ([]string, []string) {
	return d.engineIDs, d.podNames
}

func TestWithDrainingTargetsFiltersEngineIDs(t *testing.T) {
	directory := WithDrainingTargets(
		drainingDirectoryStub{
			targets: []EngineTarget{
				{EngineID: "engine-a", Addr: "engine-a:50052", PodName: "engine-a"},
				{EngineID: "engine-b", Addr: "engine-b:50052", PodName: "engine-b"},
			},
		},
		[]string{"engine-a"},
		nil,
	)

	targets, err := directory.ListReady(context.Background())
	if err != nil {
		t.Fatalf("ListReady() err=%v", err)
	}
	if len(targets) != 1 || targets[0].EngineID != "engine-b" {
		t.Fatalf("unexpected targets=%v", targets)
	}
}

func TestWithDrainingTargetsFiltersPodNames(t *testing.T) {
	directory := WithDrainingTargets(
		drainingDirectoryStub{
			targets: []EngineTarget{
				{EngineID: "engine-a", Addr: "engine-a:50052", PodName: "pod-a"},
				{EngineID: "engine-b", Addr: "engine-b:50052", PodName: "pod-b"},
			},
		},
		nil,
		[]string{"pod-b"},
	)

	targets, err := directory.ListReady(context.Background())
	if err != nil {
		t.Fatalf("ListReady() err=%v", err)
	}
	if len(targets) != 1 || targets[0].PodName != "pod-a" {
		t.Fatalf("unexpected targets=%v", targets)
	}
}

func TestWithDrainingTargetsFallsBackWhenAllTargetsAreDraining(t *testing.T) {
	directory := WithDrainingTargets(
		drainingDirectoryStub{
			targets: []EngineTarget{
				{EngineID: "engine-a", Addr: "engine-a:50052", PodName: "pod-a"},
			},
		},
		[]string{"engine-a"},
		nil,
	)

	targets, err := directory.ListReady(context.Background())
	if err != nil {
		t.Fatalf("ListReady() err=%v", err)
	}
	if len(targets) != 1 || targets[0].EngineID != "engine-a" {
		t.Fatalf("unexpected targets=%v", targets)
	}
}

func TestWithDynamicDrainingTargetsFiltersProviderTargets(t *testing.T) {
	directory := WithDynamicDrainingTargets(
		drainingDirectoryStub{
			targets: []EngineTarget{
				{EngineID: "engine-a", Addr: "engine-a:50052", PodName: "pod-a"},
				{EngineID: "engine-b", Addr: "engine-b:50052", PodName: "pod-b"},
			},
		},
		drainingProviderStub{podNames: []string{"pod-b"}},
	)

	targets, err := directory.ListReady(context.Background())
	if err != nil {
		t.Fatalf("ListReady() err=%v", err)
	}
	if len(targets) != 1 || targets[0].EngineID != "engine-a" {
		t.Fatalf("unexpected targets=%v", targets)
	}
}
