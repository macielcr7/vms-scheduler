package device_health_snapshot

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	devicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/domain/entity/system/device_health_snapshot"
	portscommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
)

type fleetFixture struct {
	dvrs, camerasPerDvr int
	latency             time.Duration
	readRPC, sql        int
	failedDvr           uint64
}

func (f *fleetFixture) call(sql int) {
	f.readRPC++
	f.sql += sql
	if f.latency > 0 {
		time.Sleep(f.latency)
	}
}
func (f *fleetFixture) dvr(id uint64) runtimeentity.Dvr {
	return runtimeentity.Dvr{ID: id, Name: "DVR", Status: "active", Manufacturer: "hikvision"}
}
func (f *fleetFixture) camera(id uint64) runtimeentity.Camera {
	return runtimeentity.Camera{ID: id, DvrID: (id-1)/uint64(f.camerasPerDvr) + 1, Name: "Camera", Status: "active", Channel: 1, RecordingEnabled: true}
}
func (f *fleetFixture) ListActiveDvrs(context.Context, requestcontext.RequestContext) ([]runtimeentity.Dvr, error) {
	f.call(1)
	out := make([]runtimeentity.Dvr, 0, f.dvrs)
	for i := 1; i <= f.dvrs; i++ {
		out = append(out, f.dvr(uint64(i)))
	}
	return out, nil
}
func (f *fleetFixture) ListCamerasByDvr(_ context.Context, _ requestcontext.RequestContext, id uint64) ([]runtimeentity.Camera, error) {
	f.call(2)
	out := make([]runtimeentity.Camera, 0, f.camerasPerDvr)
	for i := 1; i <= f.camerasPerDvr; i++ {
		out = append(out, f.camera((id-1)*uint64(f.camerasPerDvr)+uint64(i)))
	}
	return out, nil
}
func (f *fleetFixture) GetDvrRuntime(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Dvr, error) {
	return runtimeentity.Dvr{}, nil
}
func (f *fleetFixture) GetCamera(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Camera, error) {
	return runtimeentity.Camera{}, nil
}
func (f *fleetFixture) ListDvrHealthPage(_ context.Context, _ requestcontext.RequestContext, after uint64, limit, maxBytes uint32) (schedulerrepo.DvrHealthPage, error) {
	f.call(1)
	if limit > healthDvrPageSize || maxBytes > healthPageBytes {
		return schedulerrepo.DvrHealthPage{}, fmt.Errorf("unbounded DVR page")
	}
	out := schedulerrepo.DvrHealthPage{Items: make([]runtimeentity.Dvr, 0, limit)}
	for id := after + 1; id <= uint64(f.dvrs); id++ {
		if len(out.Items) == int(limit) {
			out.HasMore = true
			out.NextAfterID = id - 1
			break
		}
		out.Items = append(out.Items, f.dvr(id))
	}
	return out, nil
}
func (f *fleetFixture) ListCameraHealthPage(_ context.Context, _ requestcontext.RequestContext, ids []uint64, after uint64, limit, maxBytes uint32) (schedulerrepo.CameraHealthPage, error) {
	f.call(1)
	if len(ids) > healthDvrPageSize || limit > healthCameraPageSize || maxBytes > healthPageBytes {
		return schedulerrepo.CameraHealthPage{}, fmt.Errorf("unbounded camera page")
	}
	for _, id := range ids {
		if id == f.failedDvr {
			return schedulerrepo.CameraHealthPage{}, errors.New("fixture camera read failure")
		}
	}
	out := schedulerrepo.CameraHealthPage{Items: make([]runtimeentity.Camera, 0, limit)}
	for _, id := range ids {
		for i := 1; i <= f.camerasPerDvr; i++ {
			cameraID := (id-1)*uint64(f.camerasPerDvr) + uint64(i)
			if cameraID <= after {
				continue
			}
			if len(out.Items) == int(limit) {
				out.HasMore = true
				out.NextAfterID = out.Items[len(out.Items)-1].ID
				return out, nil
			}
			out.Items = append(out.Items, f.camera(cameraID))
		}
	}
	return out, nil
}

type legacyFleet struct{ fixture *fleetFixture }

func (l legacyFleet) ListActiveDvrs(ctx context.Context, r requestcontext.RequestContext) ([]runtimeentity.Dvr, error) {
	return l.fixture.ListActiveDvrs(ctx, r)
}
func (l legacyFleet) ListCamerasByDvr(ctx context.Context, r requestcontext.RequestContext, id uint64) ([]runtimeentity.Camera, error) {
	return l.fixture.ListCamerasByDvr(ctx, r, id)
}
func (l legacyFleet) GetDvrRuntime(ctx context.Context, r requestcontext.RequestContext, id uint64) (runtimeentity.Dvr, error) {
	return l.fixture.GetDvrRuntime(ctx, r, id)
}
func (l legacyFleet) GetCamera(ctx context.Context, r requestcontext.RequestContext, id uint64) (runtimeentity.Camera, error) {
	return l.fixture.GetCamera(ctx, r, id)
}

type fixtureSnapshots struct {
	calls, sql         int
	latency            time.Duration
	legacy             bool
	rejectCamera       uint64
	accepted           map[string]bool
	maxItems, maxBytes int
	firstSuccess       time.Time
}

func (f *fixtureSnapshots) UpsertDeviceHealthSnapshots(_ context.Context, _ requestcontext.RequestContext, items []devicehealthsnapshot.Snapshot) error {
	f.calls++
	if f.latency > 0 {
		time.Sleep(f.latency)
	}
	if f.legacy {
		f.sql += 2 * len(items)
	} else {
		f.sql++
	}
	bytes := 0
	for _, s := range items {
		bytes += snapshotWireBudget(s)
	}
	if len(items) > f.maxItems {
		f.maxItems = len(items)
	}
	if bytes > f.maxBytes {
		f.maxBytes = bytes
	}
	for _, s := range items {
		if s.ResourceType == "camera" && s.ResourceID == f.rejectCamera {
			return portscommon.ErrInvalidArgument
		}
	}
	if f.firstSuccess.IsZero() {
		f.firstSuccess = time.Now()
	}
	if f.accepted != nil {
		for _, s := range items {
			f.accepted[fmt.Sprintf("%s:%d", s.ResourceType, s.ResourceID)] = true
		}
	}
	return nil
}

func TestPagedCaptureContinuesAcrossGroupAndItemFailures(t *testing.T) {
	catalog := &fleetFixture{dvrs: 4, camerasPerDvr: 2, failedDvr: 2}
	snapshots := &fixtureSnapshots{rejectCamera: 6, accepted: make(map[string]bool)}
	out, err := (RunDeviceHealthSnapshotCapture{Catalog: catalog, Snapshots: snapshots}).Execute(context.Background(), RunInput{})
	if err == nil {
		t.Fatal("expected failures to be reported to cron")
	}
	if out.DvrsScanned != 4 || out.CamerasScanned != 6 || out.SnapshotsSent != 9 || out.FailedResources != 2 {
		t.Fatalf("unexpected result: %+v, err=%v", out, err)
	}
	if snapshots.accepted["camera:3"] || snapshots.accepted["camera:4"] || snapshots.accepted["camera:6"] {
		t.Fatal("failed camera group or item was written")
	}
	for _, key := range []string{"dvr:1", "dvr:2", "dvr:3", "dvr:4", "camera:1", "camera:2", "camera:5", "camera:7", "camera:8"} {
		if !snapshots.accepted[key] {
			t.Errorf("missing successful snapshot %s", key)
		}
	}
	if snapshots.maxItems > maxSnapshotBatch || snapshots.maxBytes > healthSnapshotBytes {
		t.Fatal("batch exceeded bounds")
	}
}
func TestPagedFleetRPCAndSQLCounts(t *testing.T) {
	catalog := &fleetFixture{dvrs: 1000, camerasPerDvr: 16}
	snapshots := &fixtureSnapshots{}
	out, err := (RunDeviceHealthSnapshotCapture{Catalog: catalog, Snapshots: snapshots}).Execute(context.Background(), RunInput{})
	if err != nil {
		t.Fatal(err)
	}
	if out.SnapshotsSent != 17000 || catalog.readRPC != 50 || snapshots.calls != 34 || catalog.sql+snapshots.sql != 84 {
		t.Fatalf("out=%+v reads=%d writes=%d sql=%d", out, catalog.readRPC, snapshots.calls, catalog.sql+snapshots.sql)
	}
	if snapshots.maxItems > 500 || snapshots.maxBytes > healthSnapshotBytes {
		t.Fatal("batch exceeded bounds")
	}
}
func BenchmarkFleetSnapshotCapture(b *testing.B) {
	for _, delay := range []time.Duration{0, time.Millisecond} {
		for _, paged := range []bool{false, true} {
			name := "legacy"
			if paged {
				name = "paged"
			}
			b.Run(fmt.Sprintf("%s_latency_%s", name, delay), func(b *testing.B) {
				b.ReportAllocs()
				var rpc, sql int
				var oldestAge time.Duration
				for i := 0; i < b.N; i++ {
					catalog := &fleetFixture{dvrs: 1000, camerasPerDvr: 16, latency: delay}
					snapshots := &fixtureSnapshots{legacy: !paged, latency: delay}
					uc := RunDeviceHealthSnapshotCapture{Snapshots: snapshots}
					if paged {
						uc.Catalog = catalog
					} else {
						uc.Catalog = legacyFleet{catalog}
					}
					out, err := uc.Execute(context.Background(), RunInput{})
					if err != nil || out.SnapshotsSent != 17000 {
						b.Fatalf("out=%+v err=%v", out, err)
					}
					oldestAge += time.Since(snapshots.firstSuccess)
					rpc += catalog.readRPC + snapshots.calls
					sql += catalog.sql + snapshots.sql
				}
				b.ReportMetric(float64(rpc)/float64(b.N), "rpc/tick")
				b.ReportMetric(float64(sql)/float64(b.N), "sql/tick")
				b.ReportMetric(float64(oldestAge)/float64(time.Millisecond)/float64(b.N), "oldest_ms/tick")
			})
		}
	}
}
func BenchmarkSyntheticCameraPage(b *testing.B) {
	f := &fleetFixture{dvrs: 100, camerasPerDvr: 16}
	ids := make([]uint64, 100)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := f.ListCameraHealthPage(context.Background(), requestcontext.RequestContext{}, ids, 0, healthCameraPageSize, healthPageBytes); err != nil {
			b.Fatal(err)
		}
	}
}
