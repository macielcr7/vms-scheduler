package device_health_snapshot

import (
	"context"
	"errors"
	"testing"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	devicehealthsnapshot "github.com/macielcr7/vms-scheduler/internal/domain/entity/system/device_health_snapshot"
)

type catalogRepoStub struct {
	dvrsByCall    []runtimeentity.Dvr
	camerasByDvr  map[uint64][]runtimeentity.Camera
	camerasErrors map[uint64]error
}

func (s catalogRepoStub) ListActiveDvrs(context.Context, requestcontext.RequestContext) ([]runtimeentity.Dvr, error) {
	return s.dvrsByCall, nil
}

func (s catalogRepoStub) ListCamerasByDvr(_ context.Context, _ requestcontext.RequestContext, dvrID uint64) ([]runtimeentity.Camera, error) {
	if err := s.camerasErrors[dvrID]; err != nil {
		return nil, err
	}
	return s.camerasByDvr[dvrID], nil
}

func (s catalogRepoStub) GetDvrRuntime(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Dvr, error) {
	return runtimeentity.Dvr{}, nil
}

func (s catalogRepoStub) GetCamera(context.Context, requestcontext.RequestContext, uint64) (runtimeentity.Camera, error) {
	return runtimeentity.Camera{}, nil
}

type snapshotRepoSpy struct {
	calls [][]devicehealthsnapshot.Snapshot
	err   error
}

func (s *snapshotRepoSpy) UpsertDeviceHealthSnapshots(_ context.Context, _ requestcontext.RequestContext, items []devicehealthsnapshot.Snapshot) error {
	copied := make([]devicehealthsnapshot.Snapshot, len(items))
	copy(copied, items)
	s.calls = append(s.calls, copied)
	return s.err
}

func TestExecute_BatchesDvrsAndCameras(t *testing.T) {
	t.Parallel()

	catalog := catalogRepoStub{
		dvrsByCall: []runtimeentity.Dvr{
			{ID: 10, Name: "DVR A", Status: "ACTIVE", Manufacturer: " HIKVISION ", Model: " DS-7200 ", SerialNumber: " sn-1 ", Firmware: " v1 "},
			{ID: 20, Name: "DVR B", Status: "offline"},
		},
		camerasByDvr: map[uint64][]runtimeentity.Camera{
			10: {
				{ID: 101, DvrID: 10, Channel: 1, Name: " Cam 1 ", Status: "ACTIVE", Model: " Bullet ", RecordingEnabled: true, StreamingEnabled: true, ContinuousStreamEnabled: false},
			},
			20: {
				{ID: 201, DvrID: 20, Channel: 2, Name: "", Status: "", RecordingEnabled: false, StreamingEnabled: false, ContinuousStreamEnabled: true},
			},
		},
	}
	snapshots := &snapshotRepoSpy{}
	uc := RunDeviceHealthSnapshotCapture{Catalog: catalog, Snapshots: snapshots}

	out, err := uc.Execute(context.Background(), RunInput{})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if out.DvrsScanned != 2 || out.CamerasScanned != 2 || out.SnapshotsSent != 4 || out.Flushes != 1 || out.FailedResources != 0 {
		t.Fatalf("output = %+v", out)
	}
	if len(snapshots.calls) != 1 || len(snapshots.calls[0]) != 4 {
		t.Fatalf("calls = %#v", snapshots.calls)
	}
	if snapshots.calls[0][0].ResourceType != "dvr" || snapshots.calls[0][0].Manufacturer == nil || *snapshots.calls[0][0].Manufacturer != "hikvision" {
		t.Fatalf("dvr snapshot = %+v", snapshots.calls[0][0])
	}
	if snapshots.calls[0][1].ResourceType != "camera" || snapshots.calls[0][1].DvrID == nil || *snapshots.calls[0][1].DvrID != 10 {
		t.Fatalf("camera snapshot = %+v", snapshots.calls[0][1])
	}
	if snapshots.calls[0][3].Name != "Camera 201" || snapshots.calls[0][3].Status != "inactive" {
		t.Fatalf("camera fallback snapshot = %+v", snapshots.calls[0][3])
	}
}

func TestExecute_ContinuesWhenCameraListingFails(t *testing.T) {
	t.Parallel()

	catalog := catalogRepoStub{
		dvrsByCall: []runtimeentity.Dvr{{ID: 10, Name: "DVR A", Status: "active"}},
		camerasErrors: map[uint64]error{
			10: errors.New("dial failed"),
		},
	}
	snapshots := &snapshotRepoSpy{}
	uc := RunDeviceHealthSnapshotCapture{Catalog: catalog, Snapshots: snapshots}

	out, err := uc.Execute(context.Background(), RunInput{})
	if err == nil || err.Error() == "" {
		t.Fatalf("expected joined error, got %v", err)
	}
	if out.SnapshotsSent != 1 || out.FailedResources != 1 {
		t.Fatalf("output = %+v", out)
	}
}

func TestExecute_RequiresDependencies(t *testing.T) {
	t.Parallel()

	_, err := (RunDeviceHealthSnapshotCapture{}).Execute(context.Background(), RunInput{})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("err = %v", err)
	}
}
