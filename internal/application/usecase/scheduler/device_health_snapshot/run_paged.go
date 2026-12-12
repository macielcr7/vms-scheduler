package device_health_snapshot

import (
	"context"
	"errors"
	"fmt"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	devicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/domain/entity/system/device_health_snapshot"
	portscommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
)

const (
	healthDvrPageSize    = 100
	healthCameraPageSize = 500
	healthPageBytes      = 128 * 1024
	// The remainder accounts for the protobuf request envelope and correlation ID.
	healthSnapshotBytes = healthPageBytes - 1024
	maxRememberedErrors = 20
)

type pagedCapture struct {
	ctx           context.Context
	rctx          requestcontext.RequestContext
	pages         schedulerrepo.CatalogHealthPager
	snapshots     systemrepo.DeviceHealthSnapshotRepository
	output        RunOutput
	buffer        []devicehealthsnapshot.Snapshot
	bufferBytes   int
	runErrors     []error
	omittedErrors int
}

func (u RunDeviceHealthSnapshotCapture) executePaged(ctx context.Context, pages schedulerrepo.CatalogHealthPager) (RunOutput, error) {
	run := pagedCapture{ctx: ctx, rctx: baseRequestContext(ctx), pages: pages, snapshots: u.Snapshots, buffer: make([]devicehealthsnapshot.Snapshot, 0, maxSnapshotBatch)}
	var after uint64
	for {
		if err := ctx.Err(); err != nil {
			run.fail(err, 0)
			break
		}
		page, err := pages.ListDvrHealthPage(ctx, run.rctx, after, healthDvrPageSize, healthPageBytes)
		if err != nil {
			run.fail(fmt.Errorf("list DVR health page after %d: %w", after, err), 0)
			break
		}
		if page.HasMore && (len(page.Items) == 0 || page.NextAfterID <= after) {
			run.fail(fmt.Errorf("DVR health cursor did not advance"), 0)
			break
		}
		ids := make([]uint64, 0, len(page.Items))
		for _, dvr := range page.Items {
			ids = append(ids, dvr.ID)
			run.output.DvrsScanned++
			run.appendSnapshot(buildDvrSnapshot(dvr.Normalize()))
		}
		if len(ids) != 0 {
			run.captureCameras(ids, 0)
		}
		if !page.HasMore {
			break
		}
		after = page.NextAfterID
	}
	run.flush()
	if run.omittedErrors > 0 {
		run.runErrors = append(run.runErrors, fmt.Errorf("%d further capture errors omitted", run.omittedErrors))
	}
	return run.output, errors.Join(run.runErrors...)
}

func (r *pagedCapture) captureCameras(ids []uint64, after uint64) {
	for {
		if err := r.ctx.Err(); err != nil {
			r.fail(err, len(ids))
			return
		}
		page, err := r.pages.ListCameraHealthPage(r.ctx, r.rctx, ids, after, healthCameraPageSize, healthPageBytes)
		if err != nil {
			// A failed group is bisected to preserve progress for unrelated DVRs.
			// Do not amplify an unavailable Database or a cancelled job.
			if len(ids) > 1 && !errors.Is(err, portscommon.ErrUnavailable) && r.ctx.Err() == nil {
				r.remember(fmt.Errorf("camera page for %d DVRs after %d: %w", len(ids), after, err))
				mid := len(ids) / 2
				r.captureCameras(ids[:mid], after)
				r.captureCameras(ids[mid:], after)
			} else {
				r.fail(fmt.Errorf("camera page for DVRs %v after %d: %w", ids, after, err), len(ids))
			}
			return
		}
		if page.HasMore && (len(page.Items) == 0 || page.NextAfterID <= after) {
			r.fail(fmt.Errorf("camera health cursor did not advance"), len(ids))
			return
		}
		r.output.CamerasScanned += len(page.Items)
		for _, camera := range page.Items {
			r.appendSnapshot(buildCameraSnapshot(camera.Normalize()))
		}
		if !page.HasMore {
			return
		}
		after = page.NextAfterID
	}
}

// snapshotWireBudget is deliberately conservative for the nested protobuf item,
// including tags, varints and optional scalar fields.
func snapshotWireBudget(s devicehealthsnapshot.Snapshot) int {
	n := 128 + len(s.ResourceType) + len(s.Name) + len(s.Status) + len(string(s.Source))
	for _, p := range []*string{s.Manufacturer, s.Model, s.SerialNumber, s.FirmwareVersion} {
		if p != nil {
			n += len(*p)
		}
	}
	return n
}

func (r *pagedCapture) appendSnapshot(snapshot devicehealthsnapshot.Snapshot) {
	snapshot = snapshot.Normalize()
	size := snapshotWireBudget(snapshot)
	if size > healthSnapshotBytes {
		r.fail(fmt.Errorf("snapshot %s %d exceeds byte limit", snapshot.ResourceType, snapshot.ResourceID), 1)
		return
	}
	if len(r.buffer) >= maxSnapshotBatch || r.bufferBytes+size > healthSnapshotBytes {
		r.flush()
	}
	r.buffer = append(r.buffer, snapshot)
	r.bufferBytes += size
}

func (r *pagedCapture) flush() {
	if len(r.buffer) == 0 {
		return
	}
	r.submit(r.buffer)
	clear(r.buffer)
	r.buffer = r.buffer[:0]
	r.bufferBytes = 0
}

func (r *pagedCapture) submit(items []devicehealthsnapshot.Snapshot) {
	if err := r.snapshots.UpsertDeviceHealthSnapshots(r.ctx, r.rctx, items); err != nil {
		if len(items) > 1 && errors.Is(err, portscommon.ErrInvalidArgument) && r.ctx.Err() == nil {
			r.remember(fmt.Errorf("snapshot batch of %d rejected: %w", len(items), err))
			mid := len(items) / 2
			r.submit(items[:mid])
			r.submit(items[mid:])
			return
		}
		r.fail(fmt.Errorf("snapshot batch of %d: %w", len(items), err), len(items))
		return
	}
	r.output.SnapshotsSent += len(items)
	r.output.Flushes++
}

func (r *pagedCapture) remember(err error) {
	if len(r.runErrors) < maxRememberedErrors {
		r.runErrors = append(r.runErrors, err)
	} else {
		r.omittedErrors++
	}
}

func (r *pagedCapture) fail(err error, resources int) {
	r.output.FailedResources += resources
	r.remember(err)
}
