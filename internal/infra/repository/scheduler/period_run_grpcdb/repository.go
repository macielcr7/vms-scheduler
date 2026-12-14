package period_run_grpcdb

import (
	"context"
	"fmt"

	periodrunpb "github.com/macielcr7/vms-proto-go/gen/database/period_run"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	periodrecording "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

type Repository struct {
	client periodrunpb.VmsDatabasePeriodRunServiceClient
}

func New(client periodrunpb.VmsDatabasePeriodRunServiceClient) *Repository {
	return &Repository{client: client}
}

func (r *Repository) ListDuePeriodRuns(ctx context.Context, rctx requestcontext.RequestContext, limit uint32) (schedulerrepo.DuePeriodRuns, error) {
	if r == nil || r.client == nil {
		return schedulerrepo.DuePeriodRuns{}, fmt.Errorf("period run client is required")
	}
	out, err := r.client.ListDuePeriodRuns(ctx, &periodrunpb.ListDuePeriodRunsRequest{Context: grpcdbshared.ToCommonRequestContext(rctx), Limit: limit})
	if err != nil {
		return schedulerrepo.DuePeriodRuns{}, grpcdbshared.MapGRPCError(err)
	}
	return schedulerrepo.DuePeriodRuns{
		IDs: out.GetPeriodRecordingIds(), OldestDueAgeSeconds: out.GetOldestDueAgeSeconds(),
	}, nil
}

func (r *Repository) SchedulePeriodRun(ctx context.Context, rctx requestcontext.RequestContext, id uint64) (bool, error) {
	if r == nil || r.client == nil {
		return false, fmt.Errorf("period run client is required")
	}
	out, err := r.client.SchedulePeriodRun(ctx, &periodrunpb.SchedulePeriodRunRequest{Context: grpcdbshared.ToCommonRequestContext(rctx), PeriodRecordingId: id})
	if err != nil {
		return false, grpcdbshared.MapGRPCError(err)
	}
	return out.GetScheduled(), nil
}

func (r *Repository) ClaimPeriodRun(ctx context.Context, rctx requestcontext.RequestContext, id uint64, owner string, ttl uint32) (schedulerrepo.PeriodRun, error) {
	if r == nil || r.client == nil {
		return schedulerrepo.PeriodRun{}, fmt.Errorf("period run client is required")
	}
	out, err := r.client.ClaimPeriodRun(ctx, &periodrunpb.ClaimPeriodRunRequest{Context: grpcdbshared.ToCommonRequestContext(rctx), PeriodRecordingId: id, OwnerToken: owner, TtlSeconds: ttl})
	if err != nil {
		return schedulerrepo.PeriodRun{}, grpcdbshared.MapGRPCError(err)
	}
	var autoRecoveryChannel *uint32
	if out.AutoRecoveryChannel != nil {
		channel := *out.AutoRecoveryChannel
		autoRecoveryChannel = &channel
	}
	return schedulerrepo.PeriodRun{
		Acquired: out.GetAcquired(), ReplayFilePath: out.GetReplayFilePath(), ReplayStatus: out.GetReplayStatus(),
		ReplayProofSupported: out.ReplayProvenUnstarted != nil, ReplayProvenUnstarted: out.GetReplayProvenUnstarted(),
		AutoRecoveryChannel: autoRecoveryChannel,
		PeriodRecording: periodrecording.PeriodRecording{ID: out.GetPeriodRecordingId(), DvrID: out.GetDvrId(), CameraID: out.GetCameraId(), UserID: out.GetUserId(),
			StartTime: grpcdbshared.TsToTime(out.GetStartTime()), EndTime: grpcdbshared.TsToTime(out.GetEndTime()), ReleaseAt: grpcdbshared.TsToTime(out.GetReleaseAt()),
			Status: out.GetPeriodStatus(), ReplaySessionID: out.GetReplaySessionId()},
	}, nil
}

func (r *Repository) FinishPeriodRun(ctx context.Context, rctx requestcontext.RequestContext, id uint64, owner string, replayID uint64, failed, markAttempt bool, message string) (bool, error) {
	if r == nil || r.client == nil {
		return false, fmt.Errorf("period run client is required")
	}
	out, err := r.client.FinishPeriodRun(ctx, &periodrunpb.FinishPeriodRunRequest{Context: grpcdbshared.ToCommonRequestContext(rctx), PeriodRecordingId: id, OwnerToken: owner, ExpectedReplaySessionId: replayID, Failed: failed, MarkEngineAttempt: markAttempt, Message: message})
	if err != nil {
		return false, grpcdbshared.MapGRPCError(err)
	}
	return out.GetUpdated(), nil
}

var _ schedulerrepo.PeriodRunRepository = (*Repository)(nil)
