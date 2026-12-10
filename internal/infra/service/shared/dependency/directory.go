package dependency

import (
	"context"
	"fmt"
)

type DirectoryChecker[T any] struct {
	name      string
	directory interface {
		ListReady(ctx context.Context) ([]T, error)
	}
}

func NewDirectoryChecker[T any](name string, directory interface {
	ListReady(ctx context.Context) ([]T, error)
}) DirectoryChecker[T] {
	return DirectoryChecker[T]{name: name, directory: directory}
}

func (c DirectoryChecker[T]) Name() string {
	return c.name
}

func (c DirectoryChecker[T]) Check(ctx context.Context) error {
	if c.directory == nil {
		return fmt.Errorf("directory is required")
	}
	targets, err := c.directory.ListReady(ctx)
	if err != nil {
		return err
	}
	if len(targets) == 0 {
		return fmt.Errorf("no ready targets")
	}
	return nil
}
