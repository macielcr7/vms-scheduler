package single

import (
	"context"
	"testing"
)

func TestStaticDirectoryListReady_ReturnsSingleEngine(t *testing.T) {
	directory := New("vms-engine:50061")

	targets, err := directory.ListReady(context.Background())
	if err != nil {
		t.Fatalf("ListReady() error = %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("len(targets) = %d", len(targets))
	}
	if targets[0].EngineID != "single-engine" || targets[0].PodName != "single-engine" || targets[0].Addr != "vms-engine:50061" {
		t.Fatalf("target = %#v", targets[0])
	}
}
