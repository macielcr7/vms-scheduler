package device_health_snapshot

import (
	"context"
	"errors"
	"fmt"
	"strings"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	devicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/domain/entity/system/device_health_snapshot"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
)

const (
	sourceService    = "vms-scheduler"
	maxSnapshotBatch = 500
)

var ErrInvalidInput = errors.New("invalid input")

type RunInput struct{}

type RunOutput struct {
	DvrsScanned     int
	CamerasScanned  int
	SnapshotsSent   int
	Flushes         int
	FailedResources int
}

type RunDeviceHealthSnapshotCapture struct {
	Catalog   schedulerrepo.CatalogRepository
	Snapshots systemrepo.DeviceHealthSnapshotRepository
}

func (u RunDeviceHealthSnapshotCapture) Execute(ctx context.Context, _ RunInput) (RunOutput, error) {
	if u.Catalog == nil || u.Snapshots == nil {
		return RunOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}

	if pages, ok := u.Catalog.(schedulerrepo.CatalogHealthPager); ok {
		return u.executePaged(ctx, pages)
	}

	rctx := baseRequestContext(ctx)
	dvrs, err := u.Catalog.ListActiveDvrs(ctx, rctx)
	if err != nil {
		return RunOutput{}, err
	}

	output := RunOutput{DvrsScanned: len(dvrs)}
	buffer := make([]devicehealthsnapshot.Snapshot, 0, maxSnapshotBatch)
	var runErrors []error

	flush := func() {
		if len(buffer) == 0 {
			return
		}
		if err := u.Snapshots.UpsertDeviceHealthSnapshots(ctx, rctx, buffer); err != nil {
			runErrors = append(runErrors, err)
			output.FailedResources += len(buffer)
		} else {
			output.SnapshotsSent += len(buffer)
			output.Flushes++
		}
		buffer = buffer[:0]
	}

	appendSnapshot := func(snapshot devicehealthsnapshot.Snapshot) {
		buffer = append(buffer, snapshot.Normalize())
		if len(buffer) >= maxSnapshotBatch {
			flush()
		}
	}

	for _, dvr := range dvrs {
		dvr = dvr.Normalize()
		appendSnapshot(buildDvrSnapshot(dvr))

		cameras, err := u.Catalog.ListCamerasByDvr(ctx, rctx, dvr.ID)
		if err != nil {
			runErrors = append(runErrors, fmt.Errorf("list cameras by dvr %d: %w", dvr.ID, err))
			output.FailedResources++
			continue
		}
		output.CamerasScanned += len(cameras)
		for _, camera := range cameras {
			camera = camera.Normalize()
			appendSnapshot(buildCameraSnapshot(camera))
		}
	}

	flush()
	return output, errors.Join(runErrors...)
}

func buildDvrSnapshot(item runtimeentity.Dvr) devicehealthsnapshot.Snapshot {
	manufacturer := optionalString(item.Manufacturer)
	model := optionalString(item.Model)
	serialNumber := optionalString(item.SerialNumber)
	firmware := optionalString(item.Firmware)
	return devicehealthsnapshot.Snapshot{
		ResourceType:    "dvr",
		ResourceID:      item.ID,
		Name:            fallbackName(item.Name, item.ID, "DVR"),
		Status:          fallbackStatus(item.Status),
		Source:          devicehealthsnapshot.SourceCatalog,
		Manufacturer:    manufacturer,
		Model:           model,
		SerialNumber:    serialNumber,
		FirmwareVersion: firmware,
	}
}

func buildCameraSnapshot(item runtimeentity.Camera) devicehealthsnapshot.Snapshot {
	dvrID := item.DvrID
	channel := item.Channel
	recordingEnabled := item.RecordingEnabled
	streamingEnabled := item.StreamingEnabled
	continuousStreamEnabled := item.ContinuousStreamEnabled
	model := optionalString(item.Model)
	return devicehealthsnapshot.Snapshot{
		ResourceType:            "camera",
		ResourceID:              item.ID,
		Name:                    fallbackName(item.Name, item.ID, "Camera"),
		Status:                  fallbackStatus(item.Status),
		Source:                  devicehealthsnapshot.SourceCatalog,
		Model:                   model,
		DvrID:                   &dvrID,
		Channel:                 &channel,
		RecordingEnabled:        &recordingEnabled,
		StreamingEnabled:        &streamingEnabled,
		ContinuousStreamEnabled: &continuousStreamEnabled,
	}
}

func fallbackName(value string, id uint64, prefix string) string {
	if trimmed := optionalString(value); trimmed != nil {
		return *trimmed
	}
	return fmt.Sprintf("%s %d", prefix, id)
}

func fallbackStatus(value string) string {
	if trimmed := optionalString(value); trimmed != nil {
		return *trimmed
	}
	return "inactive"
}

func optionalString(value string) *string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}

func baseRequestContext(ctx context.Context) requestcontext.RequestContext {
	return requestcontext.RequestContext{
		CorrelationID: appshared.CorrelationIDFromContext(ctx),
		SourceService: sourceService,
	}
}
