package system

import (
	"context"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	devicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/domain/entity/system/device_health_snapshot"
)

type DeviceHealthSnapshotRepository interface {
	UpsertDeviceHealthSnapshots(ctx context.Context, rctx requestcontext.RequestContext, items []devicehealthsnapshot.Snapshot) error
}
