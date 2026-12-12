package grpcdb

import (
	"context"
	"fmt"

	corepb "github.com/macielcr7/vms-proto-go/gen/database/core"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/protobuf/proto"
)

// ListDvrHealthPage reads bounded active DVR metadata, without credentials.
func (r *CatalogRepository) ListDvrHealthPage(ctx context.Context, rctx requestcontext.RequestContext, after uint64, limit, maxBytes uint32) (schedulerrepo.DvrHealthPage, error) {
	if r.client == nil || r.client.Core == nil {
		return schedulerrepo.DvrHealthPage{}, fmt.Errorf("core client is required")
	}
	resp, err := r.client.Core.ListDvrHealthPage(ctx, &corepb.ListDvrHealthPageRequest{Context: grpcdbshared.ToCommonRequestContext(rctx), AfterId: after, PageSize: limit, MaxBytes: maxBytes})
	if err != nil {
		return schedulerrepo.DvrHealthPage{}, grpcdbshared.MapGRPCError(err)
	}
	if resp == nil || len(resp.GetDvrs()) > int(limit) || proto.Size(resp) > int(maxBytes) {
		return schedulerrepo.DvrHealthPage{}, fmt.Errorf("invalid DVR health page")
	}
	out := schedulerrepo.DvrHealthPage{HasMore: resp.GetHasMore(), NextAfterID: resp.GetNextAfterId(), Items: make([]runtimeentity.Dvr, 0, len(resp.GetDvrs()))}
	last := after
	for _, d := range resp.GetDvrs() {
		if d == nil || d.GetId() <= last || d.GetPassword() != "" || d.GetUsername() != "" {
			return schedulerrepo.DvrHealthPage{}, fmt.Errorf("invalid DVR health page order or credentials")
		}
		last = d.GetId()
		out.Items = append(out.Items, runtimeentity.Dvr{ID: d.GetId(), Name: d.GetName(), Status: grpcdbshared.ToDvrStatusString(d.GetStatus()), Manufacturer: d.GetManufacturer(), Model: d.GetModel(), SerialNumber: d.GetSerialNumber(), Firmware: d.GetFirmwareVersion()}.Normalize())
	}
	if out.HasMore && (len(out.Items) == 0 || out.NextAfterID != last) {
		return schedulerrepo.DvrHealthPage{}, fmt.Errorf("invalid DVR health cursor")
	}
	if !out.HasMore && out.NextAfterID != 0 {
		return schedulerrepo.DvrHealthPage{}, fmt.Errorf("unexpected DVR health cursor")
	}
	return out, nil
}

// ListCameraHealthPage reads cameras from multiple DVRs with an independent cursor.
func (r *CatalogRepository) ListCameraHealthPage(ctx context.Context, rctx requestcontext.RequestContext, dvrIDs []uint64, after uint64, limit, maxBytes uint32) (schedulerrepo.CameraHealthPage, error) {
	if r.client == nil || r.client.Core == nil {
		return schedulerrepo.CameraHealthPage{}, fmt.Errorf("core client is required")
	}
	resp, err := r.client.Core.ListCameraHealthPage(ctx, &corepb.ListCameraHealthPageRequest{Context: grpcdbshared.ToCommonRequestContext(rctx), DvrIds: dvrIDs, AfterId: after, PageSize: limit, MaxBytes: maxBytes})
	if err != nil {
		return schedulerrepo.CameraHealthPage{}, grpcdbshared.MapGRPCError(err)
	}
	if resp == nil || len(resp.GetCameras()) > int(limit) || proto.Size(resp) > int(maxBytes) {
		return schedulerrepo.CameraHealthPage{}, fmt.Errorf("invalid camera health page")
	}
	allowed := make(map[uint64]struct{}, len(dvrIDs))
	for _, id := range dvrIDs {
		allowed[id] = struct{}{}
	}
	out := schedulerrepo.CameraHealthPage{HasMore: resp.GetHasMore(), NextAfterID: resp.GetNextAfterId(), Items: make([]runtimeentity.Camera, 0, len(resp.GetCameras()))}
	last := after
	for _, c := range resp.GetCameras() {
		if c == nil || c.GetId() <= last {
			return schedulerrepo.CameraHealthPage{}, fmt.Errorf("invalid camera health page order")
		}
		if _, ok := allowed[c.GetDvrId()]; !ok {
			return schedulerrepo.CameraHealthPage{}, fmt.Errorf("camera outside requested DVR group")
		}
		last = c.GetId()
		out.Items = append(out.Items, runtimeentity.Camera{ID: c.GetId(), DvrID: c.GetDvrId(), Channel: c.GetChannel(), Name: c.GetName(), Status: grpcdbshared.ToCameraStatusString(c.GetStatus()), Model: c.GetModel(), RecordingEnabled: c.GetRecordingEnabled(), StreamingEnabled: c.GetStreamingEnabled(), ContinuousStreamEnabled: c.GetContinuousStreamEnabled()}.Normalize())
	}
	if out.HasMore && (len(out.Items) == 0 || out.NextAfterID != last) {
		return schedulerrepo.CameraHealthPage{}, fmt.Errorf("invalid camera health cursor")
	}
	if !out.HasMore && out.NextAfterID != 0 {
		return schedulerrepo.CameraHealthPage{}, fmt.Errorf("unexpected camera health cursor")
	}
	return out, nil
}

var _ schedulerrepo.CatalogHealthPager = (*CatalogRepository)(nil)
