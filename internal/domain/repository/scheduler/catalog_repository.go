package scheduler

import (
	"context"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
)

type CatalogRepository interface {
	ListActiveDvrs(ctx context.Context, rctx requestcontext.RequestContext) ([]runtimeentity.Dvr, error)
	ListCamerasByDvr(ctx context.Context, rctx requestcontext.RequestContext, dvrID uint64) ([]runtimeentity.Camera, error)
	GetDvrRuntime(ctx context.Context, rctx requestcontext.RequestContext, dvrID uint64) (runtimeentity.Dvr, error)
	GetCamera(ctx context.Context, rctx requestcontext.RequestContext, cameraID uint64) (runtimeentity.Camera, error)
}
