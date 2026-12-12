package scheduler

import (
	"context"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
)

// DvrHealthPage is an ID-ordered page of active DVRs.
type DvrHealthPage struct {
	Items       []runtimeentity.Dvr
	HasMore     bool
	NextAfterID uint64
}

// CameraHealthPage is an ID-ordered page of cameras across a DVR group.
type CameraHealthPage struct {
	Items       []runtimeentity.Camera
	HasMore     bool
	NextAfterID uint64
}

// CatalogHealthPager is an optional bounded scan capability for snapshot capture.
type CatalogHealthPager interface {
	ListDvrHealthPage(context.Context, requestcontext.RequestContext, uint64, uint32, uint32) (DvrHealthPage, error)
	ListCameraHealthPage(context.Context, requestcontext.RequestContext, []uint64, uint64, uint32, uint32) (CameraHealthPage, error)
}
