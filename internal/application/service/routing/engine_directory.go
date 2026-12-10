package routing

import "context"

type EngineTarget struct {
	EngineID string
	Addr     string
	PodName  string
	Zone     string
}

type EngineDirectory interface {
	ListReady(ctx context.Context) ([]EngineTarget, error)
}
