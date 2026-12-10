package grpcdb

import (
	"context"
	"fmt"

	corepb "github.com/macielcr7/vms-proto-go/gen/database/core"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

type CatalogRepository struct {
	client *grpcdbshared.Client
}

func NewCatalogRepository(client *grpcdbshared.Client) *CatalogRepository {
	return &CatalogRepository{client: client}
}

func (r *CatalogRepository) ListActiveDvrs(ctx context.Context, rctx requestcontext.RequestContext) ([]runtimeentity.Dvr, error) {
	if r.client == nil || r.client.Core == nil {
		return nil, fmt.Errorf("core client is required")
	}

	resp, err := r.client.Core.ListActiveDvrs(ctx, &corepb.ListActiveDvrsRequest{
		Context:            grpcdbshared.ToCommonRequestContext(rctx),
		IncludeCredentials: false,
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}

	out := make([]runtimeentity.Dvr, 0, len(resp.GetDvrs()))
	for _, item := range resp.GetDvrs() {
		if item == nil {
			continue
		}
		out = append(out, runtimeentity.Dvr{
			ID:           item.GetId(),
			Name:         item.GetName(),
			Status:       grpcdbshared.ToDvrStatusString(item.GetStatus()),
			IPAddress:    item.GetIpAddress(),
			Port:         item.GetPort(),
			Manufacturer: item.GetManufacturer(),
			Model:        item.GetModel(),
			SerialNumber: item.GetSerialNumber(),
			Firmware:     item.GetFirmwareVersion(),
		}.Normalize())
	}
	return out, nil
}

func (r *CatalogRepository) GetDvrRuntime(ctx context.Context, rctx requestcontext.RequestContext, dvrID uint64) (runtimeentity.Dvr, error) {
	if r.client == nil || r.client.Core == nil {
		return runtimeentity.Dvr{}, fmt.Errorf("core client is required")
	}

	resp, err := r.client.Core.GetDvr(ctx, &corepb.GetDvrRequest{
		Context:            grpcdbshared.ToCommonRequestContext(rctx),
		DvrId:              dvrID,
		IncludeCredentials: true,
	})
	if err != nil {
		return runtimeentity.Dvr{}, grpcdbshared.MapGRPCError(err)
	}
	item := resp.GetDvr()
	if item == nil {
		return runtimeentity.Dvr{}, fmt.Errorf("missing dvr in response")
	}

	return runtimeentity.Dvr{
		ID:           item.GetId(),
		Name:         item.GetName(),
		Status:       grpcdbshared.ToDvrStatusString(item.GetStatus()),
		IPAddress:    item.GetIpAddress(),
		Port:         item.GetPort(),
		Username:     item.GetUsername(),
		Password:     item.GetPassword(),
		Manufacturer: item.GetManufacturer(),
		Model:        item.GetModel(),
		SerialNumber: item.GetSerialNumber(),
		Firmware:     item.GetFirmwareVersion(),
	}.Normalize(), nil
}

func (r *CatalogRepository) ListCamerasByDvr(ctx context.Context, rctx requestcontext.RequestContext, dvrID uint64) ([]runtimeentity.Camera, error) {
	if r.client == nil || r.client.Core == nil {
		return nil, fmt.Errorf("core client is required")
	}

	resp, err := r.client.Core.ListCamerasByDvr(ctx, &corepb.ListCamerasByDvrRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		DvrId:   dvrID,
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}

	out := make([]runtimeentity.Camera, 0, len(resp.GetCameras()))
	for _, item := range resp.GetCameras() {
		if item == nil {
			continue
		}
		out = append(out, runtimeentity.Camera{
			ID:                      item.GetId(),
			DvrID:                   item.GetDvrId(),
			Channel:                 item.GetChannel(),
			Name:                    item.GetName(),
			StreamType:              grpcdbshared.ToStreamTypeString(item.GetStreamType()),
			Status:                  grpcdbshared.ToCameraStatusString(item.GetStatus()),
			Model:                   item.GetModel(),
			RecordingEnabled:        item.GetRecordingEnabled(),
			StreamingEnabled:        item.GetStreamingEnabled(),
			ContinuousStreamEnabled: item.GetContinuousStreamEnabled(),
		}.Normalize())
	}
	return out, nil
}

func (r *CatalogRepository) GetCamera(ctx context.Context, rctx requestcontext.RequestContext, cameraID uint64) (runtimeentity.Camera, error) {
	if r.client == nil || r.client.Core == nil {
		return runtimeentity.Camera{}, fmt.Errorf("core client is required")
	}

	resp, err := r.client.Core.GetCamera(ctx, &corepb.GetCameraRequest{
		Context:  grpcdbshared.ToCommonRequestContext(rctx),
		CameraId: cameraID,
	})
	if err != nil {
		return runtimeentity.Camera{}, grpcdbshared.MapGRPCError(err)
	}
	item := resp.GetCamera()
	if item == nil {
		return runtimeentity.Camera{}, fmt.Errorf("missing camera in response")
	}

	return runtimeentity.Camera{
		ID:                      item.GetId(),
		DvrID:                   item.GetDvrId(),
		Channel:                 item.GetChannel(),
		Name:                    item.GetName(),
		StreamType:              grpcdbshared.ToStreamTypeString(item.GetStreamType()),
		Status:                  grpcdbshared.ToCameraStatusString(item.GetStatus()),
		Model:                   item.GetModel(),
		RecordingEnabled:        item.GetRecordingEnabled(),
		StreamingEnabled:        item.GetStreamingEnabled(),
		ContinuousStreamEnabled: item.GetContinuousStreamEnabled(),
	}.Normalize(), nil
}

var _ schedulerrepo.CatalogRepository = (*CatalogRepository)(nil)
