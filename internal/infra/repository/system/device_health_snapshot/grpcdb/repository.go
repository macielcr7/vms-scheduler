package grpcdb

import (
	"context"
	"fmt"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	devicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/domain/entity/system/device_health_snapshot"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

type Repository struct {
	client *grpcdbshared.Client
}

func New(client *grpcdbshared.Client) *Repository {
	return &Repository{client: client}
}

func (r *Repository) UpsertDeviceHealthSnapshots(ctx context.Context, rctx requestcontext.RequestContext, items []devicehealthsnapshot.Snapshot) error {
	if r.client == nil || r.client.System == nil {
		return fmt.Errorf("system client is required")
	}
	reqItems := make([]*systempb.SystemDeviceHealthSnapshotInput, 0, len(items))
	for _, item := range items {
		item = item.Normalize()
		reqItems = append(reqItems, &systempb.SystemDeviceHealthSnapshotInput{
			ResourceType:            item.ResourceType,
			ResourceId:              item.ResourceID,
			Name:                    item.Name,
			Status:                  item.Status,
			Source:                  string(item.Source),
			Manufacturer:            item.Manufacturer,
			Model:                   item.Model,
			SerialNumber:            item.SerialNumber,
			FirmwareVersion:         item.FirmwareVersion,
			DvrId:                   item.DvrID,
			Channel:                 item.Channel,
			RecordingEnabled:        item.RecordingEnabled,
			StreamingEnabled:        item.StreamingEnabled,
			ContinuousStreamEnabled: item.ContinuousStreamEnabled,
		})
	}

	_, err := r.client.System.UpsertSystemDeviceHealthSnapshots(ctx, &systempb.UpsertSystemDeviceHealthSnapshotsRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		Items:   reqItems,
	})
	return grpcdbshared.MapGRPCError(err)
}

var _ systemrepo.DeviceHealthSnapshotRepository = (*Repository)(nil)
