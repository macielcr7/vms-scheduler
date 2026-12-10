package routing

import (
	"context"
	"testing"
)

type engineDirectoryStub struct {
	targets []EngineTarget
}

func (s engineDirectoryStub) ListReady(context.Context) ([]EngineTarget, error) {
	return append([]EngineTarget(nil), s.targets...), nil
}

func TestEngineDirectory_InterfaceContract(t *testing.T) {
	var dir EngineDirectory = engineDirectoryStub{
		targets: []EngineTarget{{
			EngineID: "engine-a",
			Addr:     "engine-a:50052",
			PodName:  "pod-a",
			Zone:     "zone-a",
		}},
	}

	got, err := dir.ListReady(context.Background())
	if err != nil {
		t.Fatalf("ListReady error: %v", err)
	}
	if len(got) != 1 || got[0].EngineID != "engine-a" {
		t.Fatalf("targets=%+v", got)
	}
}
