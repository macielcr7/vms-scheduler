package grpcdb

import (
	"context"
	"testing"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/grpc"
)

type recordingCoverageClient struct {
	systempb.VmsDatabaseSystemServiceClient
	request *systempb.ReconcileRecordingCoverageRequest
}

func (c *recordingCoverageClient) ReconcileRecordingCoverage(_ context.Context, req *systempb.ReconcileRecordingCoverageRequest, _ ...grpc.CallOption) (*systempb.ReconcileRecordingCoverageResponse, error) {
	c.request = req
	return &systempb.ReconcileRecordingCoverageResponse{
		Checked: 7, Opened: 3, Resolved: 1, Deferred: 2,
		RecoveryRequested: 4, RecoveryDeferred: 1,
	}, nil
}

func TestReconcileRecordingCoverageMapsRecoveryOptionsAndCounters(t *testing.T) {
	client := &recordingCoverageClient{}
	repository := New(&grpcdbshared.Client{System: client})
	report, err := repository.ReconcileRecordingCoverage(
		t.Context(), requestcontext.RequestContext{CorrelationID: "coverage-request", SourceService: "vms-scheduler"},
		25, 75, systemrepo.RecordingCoverageRecoveryOptions{Limit: 4, MaxSeconds: 900, CameraIDs: []uint64{17, 29}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if client.request == nil || client.request.Limit != 25 || client.request.GraceSeconds != 75 || client.request.AutoRecoveryLimit != 4 || client.request.AutoRecoveryMaxSeconds != 900 || len(client.request.AutoRecoveryCameraIds) != 2 || client.request.AutoRecoveryCameraIds[0] != 17 || client.request.AutoRecoveryCameraIds[1] != 29 {
		t.Fatalf("unexpected recording coverage request: %+v", client.request)
	}
	if client.request.Context.GetCorrelationId() != "coverage-request" || report.Checked != 7 || report.Opened != 3 || report.Resolved != 1 || report.Deferred != 2 || report.RecoveryRequested != 4 || report.RecoveryDeferred != 1 {
		t.Fatalf("unexpected coverage mapping: request=%+v report=%+v", client.request, report)
	}
}
