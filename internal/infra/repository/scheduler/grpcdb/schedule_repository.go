package grpcdb

import (
	"context"
	"fmt"
	"time"

	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	recordingschedule "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording_schedule"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type ScheduleRepository struct {
	client *grpcdbshared.Client
}

func NewScheduleRepository(client *grpcdbshared.Client) *ScheduleRepository {
	return &ScheduleRepository{client: client}
}

func (r *ScheduleRepository) ListDue(ctx context.Context, rctx requestcontext.RequestContext, now time.Time, limit uint32) ([]recordingschedule.Schedule, error) {
	if r.client == nil || r.client.Media == nil {
		return nil, fmt.Errorf("media client is required")
	}

	resp, err := r.client.Media.ListDueRecordingSchedules(ctx, &mediapb.ListDueRecordingSchedulesRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		Now:     timestamppb.New(now.UTC()),
		Limit:   limit,
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}

	out := make([]recordingschedule.Schedule, 0, len(resp.GetItems()))
	for _, item := range resp.GetItems() {
		if item == nil {
			continue
		}
		out = append(out, recordingschedule.Schedule{
			ID:            item.GetId(),
			DvrID:         item.GetDvrId(),
			CameraID:      item.GetCameraId(),
			UserID:        item.GetUserId(),
			ScheduleName:  item.GetScheduleName(),
			RetentionDays: item.GetEffectiveRetentionDays(),
			Enabled:       item.GetEnabled(),
			StartTime:     item.GetStartTime(),
			EndTime:       item.GetEndTime(),
			DaysOfWeek:    append([]uint32(nil), item.GetDaysOfWeek()...),
			Status:        item.GetStatus(),
			LastRunTime:   grpcdbshared.TsToTime(item.GetLastRunTime()),
			NextRunTime:   grpcdbshared.TsToTime(item.GetNextRunTime()),
		}.Normalize())
	}
	return out, nil
}

func (r *ScheduleRepository) UpdateRun(ctx context.Context, rctx requestcontext.RequestContext, scheduleID uint64, lastRun *time.Time, nextRun time.Time) error {
	if r.client == nil || r.client.Media == nil {
		return fmt.Errorf("media client is required")
	}

	req := &mediapb.UpdateRecordingScheduleRunRequest{
		Context:    grpcdbshared.ToCommonRequestContext(rctx),
		ScheduleId: scheduleID,
		NextRunTime: func() *timestamppb.Timestamp {
			if nextRun.IsZero() {
				return nil
			}
			return timestamppb.New(nextRun.UTC())
		}(),
	}
	if lastRun != nil && !lastRun.IsZero() {
		req.LastRunTime = timestamppb.New(lastRun.UTC())
	}

	_, err := r.client.Media.UpdateRecordingScheduleRun(ctx, req)
	return grpcdbshared.MapGRPCError(err)
}

var _ schedulerrepo.ScheduleRepository = (*ScheduleRepository)(nil)
