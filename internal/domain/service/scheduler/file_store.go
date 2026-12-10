package scheduler

import "context"

type FileStore interface {
	Exists(ctx context.Context, relativePath string) (bool, error)
	Delete(ctx context.Context, relativePath string) error
}
