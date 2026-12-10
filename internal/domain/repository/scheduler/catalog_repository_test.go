package scheduler

import (
	"context"
	"testing"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
)

type catalogRepositoryStub struct{}

func (catalogRepositoryStub) ListActiveDvrs(context.Context, requestcontext.RequestContext) ([]runtimeentity.Dvr, error) {
	return []runtimeentity.Dvr{{ID: 1, IPAddress: "10.0.0.7"}}, nil
}

func (catalogRepositoryStub) ListCamerasByDvr(context.Context, requestcontext.RequestContext, uint64) ([]runtimeentity.Camera, error) {
	return []runtimeentity.Camera{{ID: 9, DvrID: 1, Channel: 3}}, nil
}

func (catalogRepositoryStub) GetDvrRuntime(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Dvr, error) {
	return runtimeentity.Dvr{ID: 1, IPAddress: "10.0.0.7"}, nil
}

func (catalogRepositoryStub) GetCamera(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Camera, error) {
	return runtimeentity.Camera{ID: 9, DvrID: 1, Channel: 3}, nil
}

func TestCatalogRepositoryInterfaceContract(t *testing.T) {
	t.Parallel()

	var repo CatalogRepository = catalogRepositoryStub{}

	dvr, err := repo.GetDvrRuntime(context.Background(), requestcontext.RequestContext{}, 1)
	if err != nil {
		t.Fatalf("GetDvrRuntime error: %v", err)
	}
	camera, err := repo.GetCamera(context.Background(), requestcontext.RequestContext{}, 9)
	if err != nil {
		t.Fatalf("GetCamera error: %v", err)
	}
	if dvr.ID != 1 || camera.ID != 9 || camera.DvrID != 1 {
		t.Fatalf("dvr=%+v camera=%+v", dvr, camera)
	}
	if _, err := repo.ListActiveDvrs(context.Background(), requestcontext.RequestContext{}); err != nil {
		t.Fatalf("ListActiveDvrs error: %v", err)
	}
	if _, err := repo.ListCamerasByDvr(context.Background(), requestcontext.RequestContext{}, 1); err != nil {
		t.Fatalf("ListCamerasByDvr error: %v", err)
	}
}
