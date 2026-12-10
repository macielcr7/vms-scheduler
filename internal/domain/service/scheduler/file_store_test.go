package scheduler

import (
	"context"
	"testing"
)

type fileStoreStub struct{}

func (fileStoreStub) Exists(context.Context, string) (bool, error) { return true, nil }
func (fileStoreStub) Delete(context.Context, string) error         { return nil }

func TestFileStoreInterfaceContract(t *testing.T) {
	t.Parallel()

	var store FileStore = fileStoreStub{}
	exists, err := store.Exists(context.Background(), "recordings/15.mp4")
	if err != nil {
		t.Fatalf("Exists error: %v", err)
	}
	if !exists {
		t.Fatalf("expected exists=true")
	}
}
