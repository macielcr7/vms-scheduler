package shared

import "context"

type RuntimeComponent interface {
	Name() string
	Run(ctx context.Context) error
}

type DependencyChecker interface {
	Name() string
	Check(ctx context.Context) error
}
