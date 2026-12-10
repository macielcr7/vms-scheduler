package dependency

import (
	"context"
	"fmt"
	"os"
	"strings"
)

type PathChecker struct {
	name string
	path string
}

func NewPathChecker(name, path string) PathChecker {
	return PathChecker{name: name, path: path}
}

func (c PathChecker) Name() string {
	return c.name
}

func (c PathChecker) Check(context.Context) error {
	if strings.TrimSpace(c.path) == "" {
		return fmt.Errorf("path is required")
	}
	info, err := os.Stat(c.path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("not a directory")
	}
	return nil
}
