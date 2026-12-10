package local

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestStoreExistsAndDelete(t *testing.T) {
	baseDir := t.TempDir()
	relativePath := "recordings/2026/03/07/recording_1.dav"
	absolutePath := filepath.Join(baseDir, filepath.FromSlash(relativePath))
	if err := os.MkdirAll(filepath.Dir(absolutePath), 0o755); err != nil {
		t.Fatalf("MkdirAll() err=%v", err)
	}
	if err := os.WriteFile(absolutePath, []byte("dav-data"), 0o644); err != nil {
		t.Fatalf("WriteFile() err=%v", err)
	}

	store := NewStore(NewResolver(baseDir))

	exists, err := store.Exists(context.Background(), relativePath)
	if err != nil {
		t.Fatalf("Exists() err=%v", err)
	}
	if !exists {
		t.Fatalf("expected file to exist")
	}

	if err := store.Delete(context.Background(), relativePath); err != nil {
		t.Fatalf("Delete() err=%v", err)
	}

	exists, err = store.Exists(context.Background(), relativePath)
	if err != nil {
		t.Fatalf("Exists() after delete err=%v", err)
	}
	if exists {
		t.Fatalf("expected file to be deleted")
	}
}
