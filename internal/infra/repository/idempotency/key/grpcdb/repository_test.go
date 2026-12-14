package grpcdb

import (
	"context"
	"testing"

	idempotencypb "github.com/macielcr7/vms-proto-go/gen/database/idempotency"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

type fakeIdempotencyClient struct {
	acquireReq  *idempotencypb.AcquireIdempotencyKeyRequest
	completeReq *idempotencypb.CompleteIdempotencyKeyRequest
	failReq     *idempotencypb.FailIdempotencyKeyRequest
	releaseReq  *idempotencypb.ReleaseIdempotencyKeyRequest
	acquireResp *idempotencypb.AcquireIdempotencyKeyResponse
	acquireErr  error
	completeErr error
	failErr     error
	releaseErr  error
}

func (f *fakeIdempotencyClient) AcquireIdempotencyKey(_ context.Context, in *idempotencypb.AcquireIdempotencyKeyRequest, _ ...grpc.CallOption) (*idempotencypb.AcquireIdempotencyKeyResponse, error) {
	f.acquireReq = in
	return f.acquireResp, f.acquireErr
}

func (f *fakeIdempotencyClient) BeginIdempotencyExecution(context.Context, *idempotencypb.BeginIdempotencyExecutionRequest, ...grpc.CallOption) (*idempotencypb.BeginIdempotencyExecutionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unexpected BeginIdempotencyExecution call")
}

func (f *fakeIdempotencyClient) CompleteIdempotencyKey(_ context.Context, in *idempotencypb.CompleteIdempotencyKeyRequest, _ ...grpc.CallOption) (*idempotencypb.CompleteIdempotencyKeyResponse, error) {
	f.completeReq = in
	return &idempotencypb.CompleteIdempotencyKeyResponse{}, f.completeErr
}

func (f *fakeIdempotencyClient) FailIdempotencyKey(_ context.Context, in *idempotencypb.FailIdempotencyKeyRequest, _ ...grpc.CallOption) (*idempotencypb.FailIdempotencyKeyResponse, error) {
	f.failReq = in
	return &idempotencypb.FailIdempotencyKeyResponse{}, f.failErr
}

func (f *fakeIdempotencyClient) ReleaseIdempotencyKey(_ context.Context, in *idempotencypb.ReleaseIdempotencyKeyRequest, _ ...grpc.CallOption) (*idempotencypb.ReleaseIdempotencyKeyResponse, error) {
	f.releaseReq = in
	return &idempotencypb.ReleaseIdempotencyKeyResponse{}, f.releaseErr
}

func TestRepository_AcquireIdempotencyKey_MapsRequestAndResponse(t *testing.T) {
	t.Parallel()

	cached, _ := structpb.NewStruct(map[string]any{"accepted": true})
	client := &fakeIdempotencyClient{
		acquireResp: &idempotencypb.AcquireIdempotencyKeyResponse{
			Status:         idempotencypb.AcquireStatus_ACQUIRE_STATUS_ALREADY_COMPLETED,
			CachedResponse: cached,
		},
	}
	repo := New(&grpcdbshared.Client{Idempotency: client})

	statusValue, response, err := repo.AcquireIdempotencyKey(context.Background(), requestcontext.RequestContext{
		CorrelationID: "corr-1",
	}, "recording", "key-1", "hash-1", 90)
	if err != nil {
		t.Fatalf("AcquireIdempotencyKey error: %v", err)
	}
	if client.acquireReq == nil || client.acquireReq.GetScope() != "recording" || client.acquireReq.GetTtlSeconds() != 90 {
		t.Fatalf("request=%+v", client.acquireReq)
	}
	if statusValue != idempotencyrepo.AcquireStatusAlreadyCompleted || response["accepted"] != true {
		t.Fatalf("status=%v response=%v", statusValue, response)
	}
}

func TestRepository_CompleteAndFail_MapErrors(t *testing.T) {
	t.Parallel()

	client := &fakeIdempotencyClient{
		completeErr: status.Error(codes.Unavailable, "down"),
		failErr:     status.Error(codes.InvalidArgument, "bad request"),
		releaseErr:  status.Error(codes.NotFound, "missing"),
	}
	repo := New(&grpcdbshared.Client{Idempotency: client})

	err := repo.CompleteIdempotencyKey(context.Background(), requestcontext.RequestContext{}, "recording", "key-1", map[string]any{"id": 7})
	if err == nil || err.Error() != "unavailable" {
		t.Fatalf("complete err=%v", err)
	}
	if client.completeReq == nil || client.completeReq.GetScope() != "recording" {
		t.Fatalf("completeReq=%+v", client.completeReq)
	}

	err = repo.FailIdempotencyKey(context.Background(), requestcontext.RequestContext{}, "recording", "key-1", "boom")
	if err == nil || err.Error() != "invalid argument" {
		t.Fatalf("fail err=%v", err)
	}
	if client.failReq == nil || client.failReq.GetErrorMessage() != "boom" {
		t.Fatalf("failReq=%+v", client.failReq)
	}

	err = repo.ReleaseIdempotencyKey(context.Background(), requestcontext.RequestContext{}, "recording", "key-1", "retry later")
	if err == nil || err.Error() != "not found" {
		t.Fatalf("release err=%v", err)
	}
	if client.releaseReq == nil || client.releaseReq.GetErrorMessage() != "retry later" {
		t.Fatalf("releaseReq=%+v", client.releaseReq)
	}
}
