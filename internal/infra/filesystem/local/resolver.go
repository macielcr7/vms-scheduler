package local

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type Resolver struct {
	basePath string
}

func NewResolver(basePath string) Resolver {
	return Resolver{basePath: filepath.Clean(strings.TrimSpace(basePath))}
}

func (r Resolver) Resolve(relativePath string) (string, error) {
	if strings.TrimSpace(relativePath) == "" {
		return "", fmt.Errorf("relative path is required")
	}
	if strings.TrimSpace(r.basePath) == "" {
		return "", fmt.Errorf("base path is required")
	}

	base := filepath.Clean(r.basePath)
	resolved := filepath.Clean(filepath.Join(base, filepath.FromSlash(relativePath)))
	prefix := base + string(filepath.Separator)
	if resolved != base && !strings.HasPrefix(resolved, prefix) {
		return "", fmt.Errorf("path escapes base path: %q", relativePath)
	}
	return resolved, nil
}

func (r Resolver) EnsureBaseDir() error {
	return os.MkdirAll(r.basePath, 0o755)
}
