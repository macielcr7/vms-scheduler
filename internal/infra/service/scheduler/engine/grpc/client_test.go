package grpcengine

import (
	"context"
	"errors"
	"testing"
	"time"

	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	enginepb "github.com/macielcr7/vms-proto-go/gen/engine"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	portscommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeEngineServiceClient struct {
	startRecordReq  *enginepb.StartRecordRequest
	startRecordResp *enginepb.StartRecordResponse
	startRecordErr  error
	downloadReq     *enginepb.DownloadReplayRequest
	downloadResp    *enginepb.DownloadReplayResponse
	downloadErr     error
}

func (f *fakeEngineServiceClient) EnsureDvrSession(context.Context, *enginepb.EnsureDvrSessionRequest, ...grpc.CallOption) (*enginepb.EnsureDvrSessionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unexpected EnsureDvrSession call")
}

func (f *fakeEngineServiceClient) StartLive(context.Context, *enginepb.StartLiveRequest, ...grpc.CallOption) (*enginepb.StartLiveResponse, error) {
	return nil, nil
}

func (f *fakeEngineServiceClient) StartLiveForSession(context.Context, *enginepb.StartLiveForSessionRequest, ...grpc.CallOption) (*enginepb.StartLiveForSessionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unexpected StartLiveForSession call")
}

func (f *fakeEngineServiceClient) DiscoverDvrCatalog(context.Context, *enginepb.DiscoverDvrCatalogRequest, ...grpc.CallOption) (*enginepb.DiscoverDvrCatalogResponse, error) {
	return nil, nil
}

func (f *fakeEngineServiceClient) UpdateMediaConversionConfig(context.Context, *enginepb.UpdateMediaConversionConfigRequest, ...grpc.CallOption) (*enginepb.UpdateMediaConversionConfigResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unexpected UpdateMediaConversionConfig call")
}

func (f *fakeEngineServiceClient) StopLive(context.Context, *enginepb.StopLiveRequest, ...grpc.CallOption) (*enginepb.StopLiveResponse, error) {
	return nil, nil
}

func (f *fakeEngineServiceClient) StopLiveIfIdle(context.Context, *enginepb.StopLiveIfIdleRequest, ...grpc.CallOption) (*enginepb.StopLiveIfIdleResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unexpected StopLiveIfIdle call")
}

func (f *fakeEngineServiceClient) StartRecord(_ context.Context, in *enginepb.StartRecordRequest, _ ...grpc.CallOption) (*enginepb.StartRecordResponse, error) {
	f.startRecordReq = in
	return f.startRecordResp, f.startRecordErr
}

func (f *fakeEngineServiceClient) StartRecordContinuation(context.Context, *enginepb.StartRecordContinuationRequest, ...grpc.CallOption) (*enginepb.StartRecordContinuationResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unexpected StartRecordContinuation call")
}

func (f *fakeEngineServiceClient) StopRecord(context.Context, *enginepb.StopRecordRequest, ...grpc.CallOption) (*enginepb.StopRecordResponse, error) {
	return nil, nil
}

func (f *fakeEngineServiceClient) DownloadReplay(_ context.Context, in *enginepb.DownloadReplayRequest, _ ...grpc.CallOption) (*enginepb.DownloadReplayResponse, error) {
	f.downloadReq = in
	return f.downloadResp, f.downloadErr
}

func (f *fakeEngineServiceClient) DownloadReplayAttempt(context.Context, *enginepb.DownloadReplayAttemptRequest, ...grpc.CallOption) (*enginepb.DownloadReplayAttemptResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unexpected DownloadReplayAttempt call")
}

func TestClient_DownloadReplayRaw_MapsRequestAndResponse(t *testing.T) {
	t.Parallel()

	client := &Client{
		svc: &fakeEngineServiceClient{
			downloadResp: &enginepb.DownloadReplayResponse{
				Accepted:        true,
				Message:         "started",
				ReplaySessionId: 19,
				OwnershipConflict: &enginepb.OwnershipConflict{
					DvrId:         7,
					OwnerEngineId: "engine-1",
					OwnerAddr:     "engine-1:50052",
					FencingToken:  11,
				},
			},
		},
	}

	start := time.Date(2026, 3, 20, 11, 58, 0, 0, time.UTC)
	end := time.Date(2026, 3, 20, 12, 4, 0, 0, time.UTC)
	result, err := client.DownloadReplayRaw(context.Background(), requestcontext.RequestContext{
		CorrelationID:  " corr-1 ",
		RequestID:      " req-1 ",
		IdempotencyKey: " key-1 ",
		SourceService:  " scheduler ",
	}, schedulersvc.DownloadReplayInput{
		Dvr: runtimeentity.Dvr{
			ID:           7,
			IPAddress:    "10.0.0.7",
			Port:         37777,
			Username:     "admin",
			Password:     "secret",
			Manufacturer: "hikvision",
			Model:        "DS-7108",
		},
		CameraID:        9,
		Channel:         3,
		StreamType:      " Main ",
		Start:           start,
		End:             end,
		FilePath:        "replays/19.dav",
		ReplaySessionID: 19,
	})
	if err != nil {
		t.Fatalf("DownloadReplayRaw error: %v", err)
	}

	fakeSvc := client.svc.(*fakeEngineServiceClient)
	if fakeSvc.downloadReq == nil || fakeSvc.downloadReq.GetContext().GetCorrelationId() != "corr-1" {
		t.Fatalf("request=%+v", fakeSvc.downloadReq)
	}
	if fakeSvc.downloadReq.GetStreamType() != commonpb.StreamType_STREAM_TYPE_MAIN {
		t.Fatalf("streamType=%v", fakeSvc.downloadReq.GetStreamType())
	}
	if !fakeSvc.downloadReq.GetStartTime().AsTime().Equal(start) || !fakeSvc.downloadReq.GetEndTime().AsTime().Equal(end) {
		t.Fatalf("request=%+v", fakeSvc.downloadReq)
	}
	if !result.Accepted || result.Message != "started" || result.ReplaySessionID != 19 {
		t.Fatalf("result=%+v", result)
	}
	if result.OwnershipConflict == nil || result.OwnershipConflict.OwnerEngineID != "engine-1" {
		t.Fatalf("result=%+v", result)
	}
}

func TestClient_DownloadReplayRaw_MapsErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want error
	}{
		{name: "not_found", err: status.Error(codes.NotFound, "missing"), want: portscommon.ErrNotFound},
		{name: "invalid_argument", err: status.Error(codes.InvalidArgument, "bad"), want: portscommon.ErrInvalidArgument},
		{name: "unavailable", err: status.Error(codes.Unavailable, "down"), want: portscommon.ErrUnavailable},
		{name: "raw", err: errors.New("boom"), want: portscommon.ErrUnavailable},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := &Client{svc: &fakeEngineServiceClient{downloadErr: tc.err}}
			_, err := client.DownloadReplayRaw(context.Background(), requestcontext.RequestContext{}, schedulersvc.DownloadReplayInput{})
			if !errors.Is(err, tc.want) {
				t.Fatalf("err=%v want=%v", err, tc.want)
			}
		})
	}
}

func TestClient_StartRecordRaw_MapsRequestAndResponse(t *testing.T) {
	t.Parallel()

	client := &Client{
		svc: &fakeEngineServiceClient{
			startRecordResp: &enginepb.StartRecordResponse{
				Accepted:    true,
				Message:     "started",
				RecordingId: 15,
				OwnershipConflict: &enginepb.OwnershipConflict{
					DvrId:         7,
					OwnerEngineId: "engine-1",
					OwnerAddr:     "engine-1:50052",
					FencingToken:  11,
				},
			},
		},
	}

	result, err := client.StartRecordRaw(context.Background(), requestcontext.RequestContext{
		CorrelationID:  " corr-1 ",
		RequestID:      " req-1 ",
		IdempotencyKey: " key-1 ",
		SourceService:  " scheduler ",
	}, schedulersvc.StartRecordInput{
		Dvr: runtimeentity.Dvr{
			ID:           7,
			IPAddress:    "10.0.0.7",
			Port:         37777,
			Username:     "admin",
			Password:     "secret",
			Manufacturer: "hikvision",
			Model:        "DS-7108",
		},
		CameraID:        9,
		Channel:         3,
		StreamType:      " Main ",
		DurationSeconds: 120,
		FilePath:        "recordings/15.dav",
		RecordingID:     15,
	})
	if err != nil {
		t.Fatalf("StartRecordRaw error: %v", err)
	}

	fakeSvc := client.svc.(*fakeEngineServiceClient)
	if fakeSvc.startRecordReq == nil || fakeSvc.startRecordReq.GetContext().GetCorrelationId() != "corr-1" {
		t.Fatalf("request=%+v", fakeSvc.startRecordReq)
	}
	if fakeSvc.startRecordReq.GetStreamType() != commonpb.StreamType_STREAM_TYPE_MAIN {
		t.Fatalf("streamType=%v", fakeSvc.startRecordReq.GetStreamType())
	}
	if !result.Accepted || result.Message != "started" || result.RecordingID != 15 {
		t.Fatalf("result=%+v", result)
	}
	if result.OwnershipConflict == nil || result.OwnershipConflict.OwnerEngineID != "engine-1" {
		t.Fatalf("result=%+v", result)
	}
}

func TestClient_StartRecordRaw_MapsErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want error
	}{
		{name: "not_found", err: status.Error(codes.NotFound, "missing"), want: portscommon.ErrNotFound},
		{name: "invalid_argument", err: status.Error(codes.InvalidArgument, "bad"), want: portscommon.ErrInvalidArgument},
		{name: "unavailable", err: status.Error(codes.Unavailable, "down"), want: portscommon.ErrUnavailable},
		{name: "raw", err: errors.New("boom"), want: portscommon.ErrUnavailable},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := &Client{svc: &fakeEngineServiceClient{startRecordErr: tc.err}}
			_, err := client.StartRecordRaw(context.Background(), requestcontext.RequestContext{}, schedulersvc.StartRecordInput{})
			if !errors.Is(err, tc.want) {
				t.Fatalf("err=%v want=%v", err, tc.want)
			}
		})
	}
}
