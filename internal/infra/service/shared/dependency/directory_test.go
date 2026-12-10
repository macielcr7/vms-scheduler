package dependency

import (
	"context"
	"errors"
	"testing"
)

type fakeDirectory[T any] struct {
	targets []T
	err     error
}

func (d fakeDirectory[T]) ListReady(context.Context) ([]T, error) {
	return d.targets, d.err
}

func TestDirectoryCheckerCheck_ValidatesDirectory(t *testing.T) {
	checker := NewDirectoryChecker[string]("engine-directory", nil)

	err := checker.Check(context.Background())
	if err == nil || err.Error() != "directory is required" {
		t.Fatalf("err = %v", err)
	}
}

func TestDirectoryCheckerCheck_PropagatesErrorsAndEmptyTargets(t *testing.T) {
	checker := NewDirectoryChecker("engine-directory", fakeDirectory[string]{err: errors.New("down")})
	if err := checker.Check(context.Background()); err == nil || err.Error() != "down" {
		t.Fatalf("err = %v", err)
	}

	checker = NewDirectoryChecker("engine-directory", fakeDirectory[string]{})
	if err := checker.Check(context.Background()); err == nil || err.Error() != "no ready targets" {
		t.Fatalf("err = %v", err)
	}
}

func TestDirectoryCheckerCheck_SucceedsWithTargets(t *testing.T) {
	checker := NewDirectoryChecker("engine-directory", fakeDirectory[string]{targets: []string{"engine-a"}})

	if err := checker.Check(context.Background()); err != nil {
		t.Fatalf("Check() error = %v", err)
	}
}
