package single

import (
	"context"

	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
)

type StaticDirectory struct {
	target routingservice.EngineTarget
}

func New(addr string) *StaticDirectory {
	return &StaticDirectory{
		target: routingservice.EngineTarget{
			EngineID: "single-engine",
			Addr:     addr,
			PodName:  "single-engine",
		},
	}
}

func (d *StaticDirectory) ListReady(context.Context) ([]routingservice.EngineTarget, error) {
	return []routingservice.EngineTarget{d.target}, nil
}
