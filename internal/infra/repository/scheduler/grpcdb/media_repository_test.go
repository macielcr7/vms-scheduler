package grpcdb

import (
	"context"
	"errors"
	"testing"
	"time"

	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestNewMediaRepository_AssignsClient(t *testing.T) {
	client := &grpcdbshared.Client{}
	repo := NewMediaRepository(client)
	if repo == nil || repo.client != client {
		t.Fatalf("repo=%+v", repo)
	}
}

func TestCreateScheduledRecording_RequiresMediaClient(t *testing.T) {
	repo := NewMediaRepository(&grpcdbshared.Client{})

	_, err := repo.CreateScheduledRecording(context.Background(), requestcontext.RequestContext{}, schedulerrepo.CreateScheduledRecordingInput{})
	if err == nil || err.Error() != "media client is required" {
		t.Fatalf("err=%v", err)
	}
}

func TestUpdateRecordingStatus_RejectsInvalidStatus(t *testing.T) {
	repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{})})

	err := repo.UpdateRecordingStatus(context.Background(), requestcontext.RequestContext{}, 1, "wat")
	if err == nil || err.Error() != "invalid recording status: \"wat\"" {
		t.Fatalf("err=%v", err)
	}
}

func TestMarkConversionQueued_RejectsInvalidMediaType(t *testing.T) {
	repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{})})

	err := repo.MarkConversionQueued(context.Background(), requestcontext.RequestContext{}, conversioncandidate.Candidate{MediaType: "other", MediaID: 1})
	if err == nil || err.Error() != "invalid media type: \"other\"" {
		t.Fatalf("err=%v", err)
	}
}

func TestMarkConversionQueuedSendsCASAndChecksResponse(t *testing.T) {
	for _, kind := range []string{"recording", "replay"} {
		t.Run(kind, func(t *testing.T) {
			called := false
			repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{invokeFn: func(_ context.Context, _ string, in, out any, _ ...grpc.CallOption) error {
				called = true
				switch req := in.(type) {
				case *mediapb.UpdateRecordingRequest:
					if req.GetExpectedConversionStatus() != commonpb.ConversionStatus_CONVERSION_STATUS_PENDING || req.ExpectedConversionGeneration == nil || *req.ExpectedConversionGeneration != 42 {
						t.Fatalf("recording CAS: %+v", req)
					}
					*out.(*mediapb.UpdateRecordingResponse) = mediapb.UpdateRecordingResponse{Updated: false}
				case *mediapb.UpdateReplaySessionRequest:
					if req.GetExpectedConversionStatus() != commonpb.ConversionStatus_CONVERSION_STATUS_PENDING || req.ExpectedConversionGeneration == nil || *req.ExpectedConversionGeneration != 42 {
						t.Fatalf("replay CAS: %+v", req)
					}
					*out.(*mediapb.UpdateReplaySessionResponse) = mediapb.UpdateReplaySessionResponse{Updated: false}
				default:
					t.Fatalf("unexpected request %T", in)
				}
				return nil
			}})})
			err := repo.MarkConversionQueued(context.Background(), requestcontext.RequestContext{}, conversioncandidate.Candidate{MediaType: kind, MediaID: 1, ConversionGeneration: 42})
			if !errors.Is(err, repositorycommon.ErrConflict) || !called {
				t.Fatalf("unapplied update: called=%v err=%v", called, err)
			}
		})
	}
}

func TestMarkConversionQueuedPreservesRPCFailures(t *testing.T) {
	for _, kind := range []string{"recording", "replay"} {
		for _, tc := range []struct {
			code codes.Code
			want error
		}{{codes.Unavailable, repositorycommon.ErrUnavailable}, {codes.NotFound, repositorycommon.ErrNotFound}} {
			t.Run(kind+"/"+tc.code.String(), func(t *testing.T) {
				repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{invokeFn: func(context.Context, string, any, any, ...grpc.CallOption) error {
					return status.Error(tc.code, "database error")
				}})})
				err := repo.MarkConversionQueued(context.Background(), requestcontext.RequestContext{}, conversioncandidate.Candidate{MediaType: kind, MediaID: 1, ConversionGeneration: 42})
				if !errors.Is(err, tc.want) || errors.Is(err, repositorycommon.ErrConflict) {
					t.Fatalf("got %v, want %v", err, tc.want)
				}
			})
		}
	}
}

func TestDeleteMedia_RejectsInvalidMediaType(t *testing.T) {
	repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{})})

	err := repo.DeleteMedia(context.Background(), requestcontext.RequestContext{}, "other", 1)
	if err == nil || err.Error() != "invalid media type: \"other\"" {
		t.Fatalf("err=%v", err)
	}
}

func TestListPendingPeriodRecordings_RequestsPendingStatus(t *testing.T) {
	var req *mediapb.ListPeriodRecordingsRequest

	repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{
		invokeFn: func(_ context.Context, method string, in, out any, _ ...grpc.CallOption) error {
			if method != mediapb.VmsDatabaseMediaService_ListPeriodRecordings_FullMethodName {
				t.Fatalf("unexpected method %s", method)
			}
			req = in.(*mediapb.ListPeriodRecordingsRequest)
			*out.(*mediapb.ListPeriodRecordingsResponse) = mediapb.ListPeriodRecordingsResponse{}
			return nil
		},
	})})

	items, err := repo.ListPendingPeriodRecordings(context.Background(), requestcontext.RequestContext{}, 7)
	if err != nil {
		t.Fatalf("ListPendingPeriodRecordings() err=%v", err)
	}
	if len(items) != 0 {
		t.Fatalf("len(items)=%d want 0", len(items))
	}
	if req == nil {
		t.Fatalf("expected request to be captured")
	}
	if req.GetStatus() != mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_PENDING {
		t.Fatalf("status=%v want pending", req.GetStatus())
	}
	if req.GetPerPage() != 7 || req.GetSort() != "release_at" || req.GetOrder() != "asc" {
		t.Fatalf("req=%+v", req)
	}
}

func TestListReleasedPeriodRecordings_RequestsScheduledStatusAndFiltersByReleaseAt(t *testing.T) {
	var req *mediapb.ListPeriodRecordingsRequest
	deadline := time.Date(2026, 3, 20, 21, 45, 59, 0, time.UTC)

	repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{
		invokeFn: func(_ context.Context, method string, in, out any, _ ...grpc.CallOption) error {
			if method != mediapb.VmsDatabaseMediaService_ListPeriodRecordings_FullMethodName {
				t.Fatalf("unexpected method %s", method)
			}
			req = in.(*mediapb.ListPeriodRecordingsRequest)
			*out.(*mediapb.ListPeriodRecordingsResponse) = mediapb.ListPeriodRecordingsResponse{
				Items: []*mediapb.PeriodRecording{
					{Id: 1, ReleaseAt: timestamppb.New(deadline.Add(-time.Second))},
					{Id: 2, ReleaseAt: timestamppb.New(deadline)},
					{Id: 3, ReleaseAt: timestamppb.New(deadline.Add(time.Second))},
				},
			}
			return nil
		},
	})})

	items, err := repo.ListReleasedPeriodRecordings(context.Background(), requestcontext.RequestContext{}, deadline, 10)
	if err != nil {
		t.Fatalf("ListReleasedPeriodRecordings() err=%v", err)
	}
	if req == nil {
		t.Fatalf("expected request to be captured")
	}
	if req.GetStatus() != mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_SCHEDULED {
		t.Fatalf("status=%v want scheduled", req.GetStatus())
	}
	if len(items) != 2 || items[0].ID != 1 || items[1].ID != 2 {
		t.Fatalf("items=%+v", items)
	}
}

func TestListPendingConversion_InterleavesCompletedCaptures(t *testing.T) {
	var (
		recordingReq *mediapb.ListPendingConversionRecordingsRequest
		replayReq    *mediapb.ListPendingConversionReplaySessionsRequest
	)

	repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{
		invokeFn: func(_ context.Context, method string, in, out any, _ ...grpc.CallOption) error {
			switch method {
			case mediapb.VmsDatabaseMediaService_ListPendingConversionRecordings_FullMethodName:
				recordingReq = in.(*mediapb.ListPendingConversionRecordingsRequest)
				*out.(*mediapb.ListPendingConversionRecordingsResponse) = mediapb.ListPendingConversionRecordingsResponse{
					Items: []*mediapb.Recording{
						{Id: 7, FilePath: "recordings/7.dav", Status: commonpb.RecordingStatus_RECORDING_STATUS_PROCESSING},
						{Id: 1, FilePath: "recordings/1.dav", Mp4FilePath: "recordings/1.mp4", Status: commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED},
						{Id: 2, FilePath: "recordings/2.dav", Mp4FilePath: "recordings/2.mp4", Status: commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED},
						{Id: 3, FilePath: "recordings/3.dav", Mp4FilePath: "recordings/3.mp4", Status: commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED},
					},
				}
			case mediapb.VmsDatabaseMediaService_ListPendingConversionReplaySessions_FullMethodName:
				replayReq = in.(*mediapb.ListPendingConversionReplaySessionsRequest)
				*out.(*mediapb.ListPendingConversionReplaySessionsResponse) = mediapb.ListPendingConversionReplaySessionsResponse{
					Items: []*mediapb.ReplaySession{
						{Id: 8, FilePath: "replays/8.dav", Status: commonpb.ReplayStatus_REPLAY_STATUS_DOWNLOADING},
						{Id: 9, FilePath: "replays/9.dav", Status: commonpb.ReplayStatus_REPLAY_STATUS_FAILED},
						{Id: 11, FilePath: "replays/11.dav", Mp4FilePath: "replays/11.mp4", Status: commonpb.ReplayStatus_REPLAY_STATUS_COMPLETED},
						{Id: 12, FilePath: "replays/12.dav", Mp4FilePath: "replays/12.mp4", Status: commonpb.ReplayStatus_REPLAY_STATUS_COMPLETED},
					},
				}
			}
			return nil
		},
	})})

	got, err := repo.ListPendingConversion(context.Background(), requestcontext.RequestContext{}, []string{"pending", "queued"}, 4)
	if err != nil {
		t.Fatalf("ListPendingConversion() err=%v", err)
	}
	if recordingReq == nil || replayReq == nil {
		t.Fatalf("expected both conversion list requests to be issued")
	}
	if recordingReq.GetLimit() != 4 || replayReq.GetLimit() != 4 {
		t.Fatalf("limits recording=%d replay=%d want 4", recordingReq.GetLimit(), replayReq.GetLimit())
	}
	if len(recordingReq.GetConversionStatuses()) != 2 || len(replayReq.GetConversionStatuses()) != 2 {
		t.Fatalf("conversion statuses recording=%v replay=%v", recordingReq.GetConversionStatuses(), replayReq.GetConversionStatuses())
	}
	if len(got) != 4 {
		t.Fatalf("len(got)=%d want 4", len(got))
	}
	assertConversionCandidate(t, got[0], "recording", 1)
	assertConversionCandidate(t, got[1], "replay", 11)
	assertConversionCandidate(t, got[2], "recording", 2)
	assertConversionCandidate(t, got[3], "replay", 12)
}

func TestListPendingConversion_RejectsInvalidConversionStatus(t *testing.T) {
	repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{})})

	_, err := repo.ListPendingConversion(context.Background(), requestcontext.RequestContext{}, []string{"other"}, 4)
	if err == nil || err.Error() != "invalid conversion status: \"other\"" {
		t.Fatalf("err=%v", err)
	}
}

func TestListExpired_InterleavesRecordingsAndReplaySessions(t *testing.T) {
	var (
		recordingReq *mediapb.ListExpiredRecordingsRequest
		replayReq    *mediapb.ListExpiredReplaySessionsRequest
	)

	repo := NewMediaRepository(&grpcdbshared.Client{Media: mediapb.NewVmsDatabaseMediaServiceClient(stubClientConn{
		invokeFn: func(_ context.Context, method string, in, out any, _ ...grpc.CallOption) error {
			switch method {
			case mediapb.VmsDatabaseMediaService_ListExpiredRecordings_FullMethodName:
				recordingReq = in.(*mediapb.ListExpiredRecordingsRequest)
				*out.(*mediapb.ListExpiredRecordingsResponse) = mediapb.ListExpiredRecordingsResponse{
					Items: []*mediapb.Recording{
						{Id: 1, FilePath: "recordings/1.dav", Mp4FilePath: "recordings/1.mp4"},
						{Id: 2, FilePath: "recordings/2.dav", Mp4FilePath: "recordings/2.mp4"},
						{Id: 3, FilePath: "recordings/3.dav", Mp4FilePath: "recordings/3.mp4"},
					},
				}
			case mediapb.VmsDatabaseMediaService_ListExpiredReplaySessions_FullMethodName:
				replayReq = in.(*mediapb.ListExpiredReplaySessionsRequest)
				*out.(*mediapb.ListExpiredReplaySessionsResponse) = mediapb.ListExpiredReplaySessionsResponse{
					Items: []*mediapb.ReplaySession{
						{Id: 21, FilePath: "replays/21.dav", Mp4FilePath: "replays/21.mp4"},
						{Id: 22, FilePath: "replays/22.dav", Mp4FilePath: "replays/22.mp4"},
					},
				}
			}
			return nil
		},
	})})

	got, err := repo.ListExpired(context.Background(), requestcontext.RequestContext{}, time.Date(2026, 3, 16, 12, 0, 0, 0, time.UTC), 30, 4)
	if err != nil {
		t.Fatalf("ListExpired() err=%v", err)
	}
	if recordingReq == nil || replayReq == nil {
		t.Fatalf("expected both cleanup list requests to be issued")
	}
	if recordingReq.GetLimit() != 4 || replayReq.GetLimit() != 4 {
		t.Fatalf("limits recording=%d replay=%d want 4", recordingReq.GetLimit(), replayReq.GetLimit())
	}
	if len(got) != 4 {
		t.Fatalf("len(got)=%d want 4", len(got))
	}
	assertCleanupCandidate(t, got[0], "recording", 1)
	assertCleanupCandidate(t, got[1], "replay", 21)
	assertCleanupCandidate(t, got[2], "recording", 2)
	assertCleanupCandidate(t, got[3], "replay", 22)
}

func TestNormalizeLimit_DefaultsToOneHundred(t *testing.T) {
	if got := normalizeLimit(0); got != 100 {
		t.Fatalf("normalizeLimit(0)=%d", got)
	}
	if got := normalizeLimit(12); got != 12 {
		t.Fatalf("normalizeLimit(12)=%d", got)
	}
}

func TestInterleaveLimitedBoundsCapacity(t *testing.T) {
	empty := interleaveLimited[int](^uint32(0), nil, nil)
	if len(empty) != 0 || cap(empty) != 0 {
		t.Fatalf("empty page allocated capacity %d", cap(empty))
	}
	items := interleaveLimited(^uint32(0), make([]int, 1000), make([]int, 1000))
	if len(items) != 1000 || cap(items) != 1000 {
		t.Fatalf("page exceeded limit: len=%d, cap=%d", len(items), cap(items))
	}
}

func TestOptionalUint64_ZeroReturnsNil(t *testing.T) {
	if got := optionalUint64(0); got != nil {
		t.Fatalf("optionalUint64(0)=%v", got)
	}
	if got := optionalUint64(9); got == nil || *got != 9 {
		t.Fatalf("optionalUint64(9)=%v", got)
	}
}

type stubInvokeFunc func(context.Context, string, any, any, ...grpc.CallOption) error

type stubClientConn struct {
	invokeFn stubInvokeFunc
}

func (s stubClientConn) Invoke(ctx context.Context, method string, in, out any, opts ...grpc.CallOption) error {
	if s.invokeFn != nil {
		return s.invokeFn(ctx, method, in, out, opts...)
	}
	return nil
}

func (stubClientConn) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, nil
}

func assertConversionCandidate(t *testing.T, got conversioncandidate.Candidate, wantType string, wantID uint64) {
	t.Helper()
	if got.MediaType != wantType || got.MediaID != wantID {
		t.Fatalf("candidate=%+v want type=%s id=%d", got, wantType, wantID)
	}
}

func assertCleanupCandidate(t *testing.T, got cleanupcandidate.Candidate, wantType string, wantID uint64) {
	t.Helper()
	if got.MediaType != wantType || got.MediaID != wantID {
		t.Fatalf("candidate=%+v want type=%s id=%d", got, wantType, wantID)
	}
}
