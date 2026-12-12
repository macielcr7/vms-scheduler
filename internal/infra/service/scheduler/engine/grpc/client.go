package grpcengine

import (
	"context"
	"fmt"
	"strings"
	"time"

	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	enginepb "github.com/macielcr7/vms-proto-go/gen/engine"
	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	portscommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
	grpcmeta "github.com/macielcr7/vms-scheduler/internal/infra/service/shared/grpcmeta"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type DialResult struct {
	Conn   *grpc.ClientConn
	Client *Client
}

type Client struct {
	svc enginepb.VmsEngineServiceClient
}

type RawClient interface {
	StartRecordRaw(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.StartRecordInput) (StartRecordResult, error)
	DownloadReplayRaw(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.DownloadReplayInput) (DownloadReplayResult, error)
}

type OwnershipConflict struct {
	DvrID         uint64
	OwnerEngineID string
	OwnerAddr     string
	FencingToken  uint64
}

type StartRecordResult struct {
	Accepted          bool
	Message           string
	RecordingID       uint64
	OwnershipConflict *OwnershipConflict
}

type DownloadReplayResult struct {
	Accepted          bool
	Message           string
	ReplaySessionID   uint64
	OwnershipConflict *OwnershipConflict
}

func Dial(ctx context.Context, addr string, dialTimeout time.Duration) (DialResult, error) {
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()

	conn, err := grpc.DialContext(
		dialCtx,
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithUnaryInterceptor(grpcmeta.UnaryClientCorrelationInterceptor(appshared.CorrelationIDFromContext)),
	)
	if err != nil {
		return DialResult{}, fmt.Errorf("dial vms-engine: %w", err)
	}

	return DialResult{
		Conn:   conn,
		Client: &Client{svc: enginepb.NewVmsEngineServiceClient(conn)},
	}, nil
}

func (c *Client) StartRecord(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.StartRecordInput) (bool, string, uint64, error) {
	resp, err := c.StartRecordRaw(ctx, rctx, in)
	if err != nil {
		return false, "", 0, err
	}
	return resp.Accepted, resp.Message, resp.RecordingID, nil
}

func (c *Client) StartRecordRaw(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.StartRecordInput) (StartRecordResult, error) {
	req := &enginepb.StartRecordRequest{
		Context:         toCommonRequestContext(rctx),
		DvrIp:           in.Dvr.IPAddress,
		CameraId:        in.CameraID,
		Channel:         in.Channel,
		StreamType:      toCommonStreamType(in.StreamType),
		DurationSeconds: in.DurationSeconds,
		FilePath:        in.FilePath,
		Dvr:             toEngineDvrRuntime(in.Dvr),
		RecordingId:     in.RecordingID,
	}
	if !in.ScheduledEnd.IsZero() {
		req.ScheduledEnd = timestamppb.New(in.ScheduledEnd)
	}
	resp, err := c.svc.StartRecord(ctx, req)
	if err != nil {
		return StartRecordResult{}, mapGRPCError(err)
	}
	return StartRecordResult{
		Accepted:          resp.GetAccepted(),
		Message:           resp.GetMessage(),
		RecordingID:       resp.GetRecordingId(),
		OwnershipConflict: mapOwnershipConflict(resp.GetOwnershipConflict()),
	}, nil
}

func (c *Client) DownloadReplay(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.DownloadReplayInput) (bool, string, uint64, error) {
	resp, err := c.DownloadReplayRaw(ctx, rctx, in)
	if err != nil {
		return false, "", 0, err
	}
	return resp.Accepted, resp.Message, resp.ReplaySessionID, nil
}

func (c *Client) DownloadReplayRaw(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.DownloadReplayInput) (DownloadReplayResult, error) {
	resp, err := c.svc.DownloadReplay(ctx, &enginepb.DownloadReplayRequest{
		Context:         toCommonRequestContext(rctx),
		DvrIp:           in.Dvr.IPAddress,
		CameraId:        in.CameraID,
		Channel:         in.Channel,
		StreamType:      toCommonStreamType(in.StreamType),
		StartTime:       timestamppb.New(in.Start.UTC()),
		EndTime:         timestamppb.New(in.End.UTC()),
		FilePath:        in.FilePath,
		Dvr:             toEngineDvrRuntime(in.Dvr),
		ReplaySessionId: in.ReplaySessionID,
	})
	if err != nil {
		return DownloadReplayResult{}, mapGRPCError(err)
	}
	return DownloadReplayResult{
		Accepted:          resp.GetAccepted(),
		Message:           resp.GetMessage(),
		ReplaySessionID:   resp.GetReplaySessionId(),
		OwnershipConflict: mapOwnershipConflict(resp.GetOwnershipConflict()),
	}, nil
}

func toCommonRequestContext(rctx requestcontext.RequestContext) *commonpb.RequestContext {
	rctx = rctx.Normalize()
	return &commonpb.RequestContext{
		CorrelationId:  rctx.CorrelationID,
		RequestId:      rctx.RequestID,
		IdempotencyKey: rctx.IdempotencyKey,
		SourceService:  rctx.SourceService,
	}
}

func toCommonStreamType(value string) commonpb.StreamType {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "main":
		return commonpb.StreamType_STREAM_TYPE_MAIN
	case "sub":
		return commonpb.StreamType_STREAM_TYPE_SUB
	default:
		return commonpb.StreamType_STREAM_TYPE_UNSPECIFIED
	}
}

func toEngineDvrRuntime(in runtimeentity.Dvr) *enginepb.DvrRuntime {
	return &enginepb.DvrRuntime{
		DvrId:        in.ID,
		IpAddress:    in.IPAddress,
		Port:         in.Port,
		Username:     in.Username,
		Password:     in.Password,
		Manufacturer: in.Manufacturer,
		Model:        in.Model,
	}
}

func mapGRPCError(err error) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return portscommon.ErrUnavailable
	}

	switch st.Code() {
	case codes.NotFound:
		return portscommon.ErrNotFound
	case codes.InvalidArgument:
		return portscommon.ErrInvalidArgument
	case codes.Unavailable, codes.DeadlineExceeded:
		return portscommon.ErrUnavailable
	default:
		return err
	}
}

func mapOwnershipConflict(in *enginepb.OwnershipConflict) *OwnershipConflict {
	if in == nil {
		return nil
	}
	return &OwnershipConflict{
		DvrID:         in.GetDvrId(),
		OwnerEngineID: in.GetOwnerEngineId(),
		OwnerAddr:     in.GetOwnerAddr(),
		FencingToken:  in.GetFencingToken(),
	}
}

var _ schedulersvc.Engine = (*Client)(nil)
var _ RawClient = (*Client)(nil)
