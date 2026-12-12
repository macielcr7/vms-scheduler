package grpcdb

import (
	"context"
	"strings"
	"testing"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	snapshot "github.com/macielcr7/vms-scheduler/internal/domain/entity/system/device_health_snapshot"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/grpc"
)

type snapshotClientStub struct {
	systempb.VmsDatabaseSystemServiceClient
	req     *systempb.UpsertSystemDeviceHealthSnapshotsRequest
	compact bool
}

func (s *snapshotClientStub) UpsertSystemDeviceHealthSnapshots(_ context.Context, req *systempb.UpsertSystemDeviceHealthSnapshotsRequest, _ ...grpc.CallOption) (*systempb.UpsertSystemDeviceHealthSnapshotsResponse, error) {
	s.req = req
	return &systempb.UpsertSystemDeviceHealthSnapshotsResponse{Compact: s.compact}, nil
}
func TestSnapshotClientRequestsCompactAndBoundsPayload(t *testing.T) {
	client := &snapshotClientStub{compact: true}
	repo := New(&grpcdbshared.Client{System: client})
	items := []snapshot.Snapshot{{ResourceType: "dvr", ResourceID: 1, Name: "DVR", Status: "active", Source: snapshot.SourceCatalog}}
	if err := repo.UpsertDeviceHealthSnapshots(context.Background(), requestcontext.RequestContext{}, items); err != nil || !client.req.GetCompact() {
		t.Fatalf("req=%v err=%v", client.req, err)
	}
	client.compact = false
	if err := repo.UpsertDeviceHealthSnapshots(context.Background(), requestcontext.RequestContext{}, items); err == nil {
		t.Fatal("legacy server acknowledgement must be rejected")
	}
	client.req = nil
	items[0].Name = strings.Repeat("x", 128*1024)
	if err := repo.UpsertDeviceHealthSnapshots(context.Background(), requestcontext.RequestContext{}, items); err == nil || client.req != nil {
		t.Fatal("oversized request was sent")
	}
}
