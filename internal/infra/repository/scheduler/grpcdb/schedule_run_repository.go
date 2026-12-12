package grpcdb

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerunpb "github.com/macielcr7/vms-proto-go/gen/database/schedule_run"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

// ScheduleRunRepository implements recording occurrence coordination using vms-database.
type ScheduleRunRepository struct {
	client schedulerunpb.VmsDatabaseScheduleRunServiceClient
}

// NewScheduleRunRepository binds the scheduler port to its dedicated gRPC client.
func NewScheduleRunRepository(client schedulerunpb.VmsDatabaseScheduleRunServiceClient) *ScheduleRunRepository {
	return &ScheduleRunRepository{client: client}
}

// Claim takes ownership of a scheduled occurrence, if it still owns the cursor.
func (r *ScheduleRunRepository) Claim(ctx context.Context, rctx requestcontext.RequestContext, ref schedulerrepo.ScheduleRunRef) (schedulerrepo.ScheduleRunClaim, error) {
	resp, err := r.client.ClaimScheduleRun(ctx, &schedulerunpb.ClaimScheduleRunRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		Run:     runRefProto(ref),
	})
	if err != nil {
		return schedulerrepo.ScheduleRunClaim{}, grpcdbshared.MapGRPCError(err)
	}
	var claimStatus schedulerrepo.ScheduleRunClaimStatus
	switch resp.GetStatus() {
	case schedulerunpb.ScheduleRunClaimStatus_SCHEDULE_RUN_CLAIM_STATUS_ACQUIRED:
		claimStatus = schedulerrepo.ScheduleRunAcquired
	case schedulerunpb.ScheduleRunClaimStatus_SCHEDULE_RUN_CLAIM_STATUS_BUSY:
		claimStatus = schedulerrepo.ScheduleRunBusy
	case schedulerunpb.ScheduleRunClaimStatus_SCHEDULE_RUN_CLAIM_STATUS_STALE:
		claimStatus = schedulerrepo.ScheduleRunStale
	}
	return schedulerrepo.ScheduleRunClaim{
		Status:         claimStatus,
		DatabaseTime:   grpcdbshared.TsToTime(resp.GetDatabaseTime()),
		LeaseExpiresAt: grpcdbshared.TsToTime(resp.GetLeaseExpiresAt()),
		ScheduledEnd:   grpcdbshared.TsToTime(resp.GetScheduledEnd()),
		DvrID:          resp.GetDvrId(), CameraID: resp.GetCameraId(),
		StartTime: resp.GetStartTime(), EndTime: resp.GetEndTime(),
		DaysOfWeek: resp.GetDaysOfWeek(),
		Outcome:    runOutcome(resp.GetOutcome()),
	}, nil
}

// Prepare records or returns the occurrence's recording and renews the lease.
func (r *ScheduleRunRepository) Prepare(ctx context.Context, rctx requestcontext.RequestContext, ref schedulerrepo.ScheduleRunRef, retentionDays uint32) (schedulerrepo.PreparedScheduleRecording, error) {
	resp, err := r.client.PrepareScheduleRecording(ctx, &schedulerunpb.PrepareScheduleRecordingRequest{
		Context:       grpcdbshared.ToCommonRequestContext(rctx),
		Run:           runRefProto(ref),
		RetentionDays: retentionDays,
	})
	if err != nil {
		return schedulerrepo.PreparedScheduleRecording{}, grpcdbshared.MapGRPCError(err)
	}
	return schedulerrepo.PreparedScheduleRecording{
		DatabaseTime:    grpcdbshared.TsToTime(resp.GetDatabaseTime()),
		LeaseExpiresAt:  grpcdbshared.TsToTime(resp.GetLeaseExpiresAt()),
		RecordingID:     resp.GetRecordingId(),
		FilePath:        resp.GetFilePath(),
		DurationSeconds: resp.GetDurationSeconds(),
		Outcome:         runOutcome(resp.GetOutcome()),
	}, nil
}

// Finish commits an occurrence outcome with its next cursor.
func (r *ScheduleRunRepository) Finish(ctx context.Context, rctx requestcontext.RequestContext, in schedulerrepo.FinishScheduleRun) error {
	var outcome schedulerunpb.ScheduleRunOutcome
	switch in.Outcome {
	case schedulerrepo.ScheduleRunStarted:
		outcome = schedulerunpb.ScheduleRunOutcome_SCHEDULE_RUN_OUTCOME_STARTED
	case schedulerrepo.ScheduleRunSkipped:
		outcome = schedulerunpb.ScheduleRunOutcome_SCHEDULE_RUN_OUTCOME_SKIPPED
	}
	_, err := r.client.FinishScheduleRun(ctx, &schedulerunpb.FinishScheduleRunRequest{
		Context:     grpcdbshared.ToCommonRequestContext(rctx),
		Run:         runRefProto(in.Ref),
		NextRunTime: timestamppb.New(in.NextRun.UTC()),
		Outcome:     outcome,
		Reason:      in.Reason,
	})
	return grpcdbshared.MapGRPCError(err)
}

// Release frees the attempt to a different scheduler without dropping its recording.
func (r *ScheduleRunRepository) Release(ctx context.Context, rctx requestcontext.RequestContext, ref schedulerrepo.ScheduleRunRef) error {
	_, err := r.client.ReleaseScheduleRun(ctx, &schedulerunpb.ReleaseScheduleRunRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		Run:     runRefProto(ref),
	})
	return grpcdbshared.MapGRPCError(err)
}

// InitializeCursor initializes a schedule that currently has no cursor.
func (r *ScheduleRunRepository) InitializeCursor(ctx context.Context, rctx requestcontext.RequestContext, scheduleID uint64, nextRun time.Time) (bool, error) {
	resp, err := r.client.InitializeScheduleCursor(ctx, &schedulerunpb.InitializeScheduleCursorRequest{
		Context:     grpcdbshared.ToCommonRequestContext(rctx),
		ScheduleId:  scheduleID,
		NextRunTime: timestamppb.New(nextRun.UTC()),
	})
	if err != nil {
		return false, grpcdbshared.MapGRPCError(err)
	}
	return resp.GetUpdated(), nil
}

func runRefProto(ref schedulerrepo.ScheduleRunRef) *schedulerunpb.ScheduleRunRef {
	return &schedulerunpb.ScheduleRunRef{
		ScheduleId:     ref.ScheduleID,
		ScheduledStart: timestamppb.New(ref.ScheduledStart.UTC()),
		AttemptToken:   ref.AttemptToken,
	}
}

func runOutcome(outcome schedulerunpb.ScheduleRunOutcome) schedulerrepo.ScheduleRunOutcome {
	switch outcome {
	case schedulerunpb.ScheduleRunOutcome_SCHEDULE_RUN_OUTCOME_STARTED:
		return schedulerrepo.ScheduleRunStarted
	case schedulerunpb.ScheduleRunOutcome_SCHEDULE_RUN_OUTCOME_SKIPPED:
		return schedulerrepo.ScheduleRunSkipped
	default:
		return ""
	}
}

var _ schedulerrepo.ScheduleRunRepository = (*ScheduleRunRepository)(nil)
