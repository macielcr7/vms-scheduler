package local

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolverResolve_ReturnsChildPath(t *testing.T) {
	resolver := NewResolver("/tmp/base")

	got, err := resolver.Resolve("nested/file.raw")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got != filepath.Clean("/tmp/base/nested/file.raw") {
		t.Fatalf("Resolve() = %q", got)
	}
}

func TestResolverResolve_RejectsEscapingPath(t *testing.T) {
	resolver := NewResolver("/tmp/base")

	_, err := resolver.Resolve("../outside.raw")
	if err == nil || err.Error() != `path escapes base path: "../outside.raw"` {
		t.Fatalf("err = %v", err)
	}
}

func TestResolverEnsureBaseDir_CreatesDirectory(t *testing.T) {
	base := filepath.Join(t.TempDir(), "nested", "base")
	resolver := NewResolver(base)

	if err := resolver.EnsureBaseDir(); err != nil {
		t.Fatalf("EnsureBaseDir() error = %v", err)
	}
	info, err := os.Stat(base)
	if err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("%q is not a directory", base)
	}
}
