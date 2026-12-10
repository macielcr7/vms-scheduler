package dependency

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestPathCheckerCheck_ValidatesPath(t *testing.T) {
	checker := NewPathChecker("spool", "")

	err := checker.Check(context.Background())
	if err == nil || err.Error() != "path is required" {
		t.Fatalf("err = %v", err)
	}
}

func TestPathCheckerCheck_RequiresDirectory(t *testing.T) {
	base := t.TempDir()
	file := filepath.Join(base, "file.txt")
	if err := os.WriteFile(file, []byte("ok"), 0o644); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}

	checker := NewPathChecker("spool", file)
	err := checker.Check(context.Background())
	if err == nil || err.Error() != "not a directory" {
		t.Fatalf("err = %v", err)
	}
}

func TestPathCheckerCheck_SucceedsForDirectory(t *testing.T) {
	checker := NewPathChecker("spool", t.TempDir())

	if err := checker.Check(context.Background()); err != nil {
		t.Fatalf("Check() error = %v", err)
	}
}
