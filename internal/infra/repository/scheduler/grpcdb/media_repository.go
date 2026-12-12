package grpcdb

import (
	"context"
	"fmt"
	"strings"
	"time"

	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	periodrecordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	recordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording"
	replaysessionentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/replay_session"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	mediaTypeRecording = "recording"
	mediaTypeReplay    = "replay"
)

type MediaRepository struct {
	client *grpcdbshared.Client
}

func NewMediaRepository(client *grpcdbshared.Client) *MediaRepository {
	return &MediaRepository{client: client}
}

func (r *MediaRepository) CreateScheduledRecording(ctx context.Context, rctx requestcontext.RequestContext, in schedulerrepo.CreateScheduledRecordingInput) (recordingentity.Recording, error) {
	if r.client == nil || r.client.Media == nil {
		return recordingentity.Recording{}, fmt.Errorf("media client is required")
	}

	recordingType := commonpb.RecordingType_RECORDING_TYPE_SCHEDULED
	resp, err := r.client.Media.CreateRecording(ctx, &mediapb.CreateRecordingRequest{
		Context:         grpcdbshared.ToCommonRequestContext(rctx),
		DvrId:           in.DvrID,
		CameraId:        in.CameraID,
		UserId:          in.UserID,
		RecordingType:   recordingType,
		StartTime:       timestamppb.New(in.StartTime.UTC()),
		EndTime:         timestamppb.New(in.EndTime.UTC()),
		DurationSeconds: in.DurationSeconds,
		ScheduleId:      optionalUint64(in.ScheduleID),
		RetentionDays:   optionalUint32(in.RetentionDays),
	})
	if err != nil {
		return recordingentity.Recording{}, grpcdbshared.MapGRPCError(err)
	}
	item := resp.GetRecording()
	if item == nil {
		return recordingentity.Recording{}, fmt.Errorf("missing recording in response")
	}

	return recordingentity.Recording{
		ID:       item.GetId(),
		FilePath: strings.TrimSpace(item.GetFilePath()),
	}, nil
}

func (r *MediaRepository) UpdateRecordingStatus(ctx context.Context, rctx requestcontext.RequestContext, recordingID uint64, status string) error {
	if r.client == nil || r.client.Media == nil {
		return fmt.Errorf("media client is required")
	}

	statusValue := grpcdbshared.ToRecordingStatus(strings.ToLower(strings.TrimSpace(status)))
	if statusValue == commonpb.RecordingStatus_RECORDING_STATUS_UNSPECIFIED {
		return fmt.Errorf("invalid recording status: %q", status)
	}

	_, err := r.client.Media.UpdateRecording(ctx, &mediapb.UpdateRecordingRequest{
		Context:     grpcdbshared.ToCommonRequestContext(rctx),
		RecordingId: recordingID,
		Status:      &statusValue,
	})
	return grpcdbshared.MapGRPCError(err)
}

func (r *MediaRepository) CreateReplaySession(ctx context.Context, rctx requestcontext.RequestContext, dvrID, cameraID, userID uint64, start, end time.Time, filePath string) (replaysessionentity.ReplaySession, error) {
	if r.client == nil || r.client.Media == nil {
		return replaysessionentity.ReplaySession{}, fmt.Errorf("media client is required")
	}

	resp, err := r.client.Media.CreateReplaySession(ctx, &mediapb.CreateReplaySessionRequest{
		Context:   grpcdbshared.ToCommonRequestContext(rctx),
		DvrId:     dvrID,
		CameraId:  cameraID,
		UserId:    userID,
		StartTime: timestamppb.New(start.UTC()),
		EndTime:   timestamppb.New(end.UTC()),
		FilePath:  strings.TrimSpace(filePath),
	})
	if err != nil {
		return replaysessionentity.ReplaySession{}, grpcdbshared.MapGRPCError(err)
	}
	item := resp.GetReplaySession()
	if item == nil {
		return replaysessionentity.ReplaySession{}, fmt.Errorf("missing replay_session in response")
	}

	return replaysessionentity.ReplaySession{
		ID:       item.GetId(),
		FilePath: strings.TrimSpace(item.GetFilePath()),
	}, nil
}

func (r *MediaRepository) UpdateReplaySessionStatus(ctx context.Context, rctx requestcontext.RequestContext, replaySessionID uint64, status string, conversionError string) error {
	if r.client == nil || r.client.Media == nil {
		return fmt.Errorf("media client is required")
	}

	statusValue, err := toReplayStatus(strings.ToLower(strings.TrimSpace(status)))
	if err != nil {
		return err
	}

	req := &mediapb.UpdateReplaySessionRequest{
		Context:         grpcdbshared.ToCommonRequestContext(rctx),
		ReplaySessionId: replaySessionID,
		Status:          &statusValue,
	}
	if trimmed := strings.TrimSpace(conversionError); trimmed != "" {
		req.ConversionError = &trimmed
	}

	_, err = r.client.Media.UpdateReplaySession(ctx, req)
	return grpcdbshared.MapGRPCError(err)
}

func (r *MediaRepository) ListPendingPeriodRecordings(ctx context.Context, rctx requestcontext.RequestContext, limit uint32) ([]periodrecordingentity.PeriodRecording, error) {
	if r.client == nil || r.client.Media == nil {
		return nil, fmt.Errorf("media client is required")
	}

	resp, err := r.client.Media.ListPeriodRecordings(ctx, &mediapb.ListPeriodRecordingsRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		Page:    1,
		PerPage: normalizeLimit(limit),
		Sort:    "release_at",
		Order:   "asc",
		Status:  mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_PENDING,
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}

	items := make([]periodrecordingentity.PeriodRecording, 0, len(resp.GetItems()))
	for _, item := range resp.GetItems() {
		items = append(items, mapPeriodRecording(item))
	}
	return items, nil
}

func (r *MediaRepository) ListReleasedPeriodRecordings(ctx context.Context, rctx requestcontext.RequestContext, releaseBefore time.Time, limit uint32) ([]periodrecordingentity.PeriodRecording, error) {
	if r.client == nil || r.client.Media == nil {
		return nil, fmt.Errorf("media client is required")
	}

	resp, err := r.client.Media.ListPeriodRecordings(ctx, &mediapb.ListPeriodRecordingsRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		Page:    1,
		PerPage: normalizeLimit(limit),
		Sort:    "release_at",
		Order:   "asc",
		Status:  mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_SCHEDULED,
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}

	items := make([]periodrecordingentity.PeriodRecording, 0, len(resp.GetItems()))
	deadline := releaseBefore.UTC()
	for _, item := range resp.GetItems() {
		mapped := mapPeriodRecording(item)
		if mapped.ReleaseAt.After(deadline) {
			break
		}
		items = append(items, mapped)
	}

	return items, nil
}

func (r *MediaRepository) GetPeriodRecording(ctx context.Context, rctx requestcontext.RequestContext, periodRecordingID uint64) (periodrecordingentity.PeriodRecording, error) {
	if r.client == nil || r.client.Media == nil {
		return periodrecordingentity.PeriodRecording{}, fmt.Errorf("media client is required")
	}

	resp, err := r.client.Media.GetPeriodRecording(ctx, &mediapb.GetPeriodRecordingRequest{
		Context:           grpcdbshared.ToCommonRequestContext(rctx),
		PeriodRecordingId: periodRecordingID,
	})
	if err != nil {
		return periodrecordingentity.PeriodRecording{}, grpcdbshared.MapGRPCError(err)
	}

	return mapPeriodRecording(resp.GetPeriodRecording()), nil
}

func (r *MediaRepository) UpdatePeriodRecordingStatus(ctx context.Context, rctx requestcontext.RequestContext, periodRecordingID uint64, patch schedulerrepo.PeriodRecordingUpdateStatusPatch) (bool, error) {
	if r.client == nil || r.client.Media == nil {
		return false, fmt.Errorf("media client is required")
	}

	req := &mediapb.UpdatePeriodRecordingStatusRequest{
		Context:           grpcdbshared.ToCommonRequestContext(rctx),
		PeriodRecordingId: periodRecordingID,
	}

	if patch.Status != nil {
		statusValue, err := toPeriodRecordingStatus(strings.ToLower(strings.TrimSpace(*patch.Status)))
		if err != nil {
			return false, err
		}
		req.Status = &statusValue
	}
	if patch.StatusMessage != nil {
		message := strings.TrimSpace(*patch.StatusMessage)
		req.StatusMessage = &message
	}
	if patch.ReplaySessionID != nil {
		req.ReplaySessionId = patch.ReplaySessionID
	}

	resp, err := r.client.Media.UpdatePeriodRecordingStatus(ctx, req)
	if err != nil {
		return false, grpcdbshared.MapGRPCError(err)
	}
	return resp.GetUpdated(), nil
}

func (r *MediaRepository) ListPendingConversion(ctx context.Context, rctx requestcontext.RequestContext, conversionStatuses []string, limit uint32) ([]conversioncandidate.Candidate, error) {
	if r.client == nil || r.client.Media == nil {
		return nil, fmt.Errorf("media client is required")
	}

	limit = normalizeLimit(limit)
	statuses, err := normalizeConversionStatuses(conversionStatuses)
	if err != nil {
		return nil, err
	}

	recResp, err := r.client.Media.ListPendingConversionRecordings(ctx, &mediapb.ListPendingConversionRecordingsRequest{
		Context:            grpcdbshared.ToCommonRequestContext(rctx),
		ConversionStatuses: statuses,
		Limit:              limit,
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}
	recordings := make([]conversioncandidate.Candidate, 0, len(recResp.GetItems()))
	for _, item := range recResp.GetItems() {
		if item.GetStatus() != commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED {
			continue
		}
		candidate, err := conversioncandidate.New(mediaTypeRecording, item.GetId(), item.GetFilePath(), item.GetMp4FilePath())
		if err != nil {
			return nil, err
		}
		candidate.ConversionStatus = conversionStatusString(item.GetConversionStatus())
		candidate.ConversionGeneration = item.GetConversionGeneration()
		candidate.SourceFrameRate = item.GetSourceFrameRate()
		recordings = append(recordings, candidate)
	}

	repResp, err := r.client.Media.ListPendingConversionReplaySessions(ctx, &mediapb.ListPendingConversionReplaySessionsRequest{
		Context:            grpcdbshared.ToCommonRequestContext(rctx),
		ConversionStatuses: statuses,
		Limit:              limit,
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}
	replays := make([]conversioncandidate.Candidate, 0, len(repResp.GetItems()))
	for _, item := range repResp.GetItems() {
		if item.GetStatus() != commonpb.ReplayStatus_REPLAY_STATUS_COMPLETED {
			continue
		}
		candidate, err := conversioncandidate.New(mediaTypeReplay, item.GetId(), item.GetFilePath(), item.GetMp4FilePath())
		if err != nil {
			return nil, err
		}
		candidate.ConversionStatus = conversionStatusString(item.GetConversionStatus())
		candidate.ConversionGeneration = item.GetConversionGeneration()
		candidate.SourceFrameRate = item.GetSourceFrameRate()
		replays = append(replays, candidate)
	}

	return interleaveLimited(limit, recordings, replays), nil
}

func normalizeConversionStatuses(input []string) ([]commonpb.ConversionStatus, error) {
	if len(input) == 0 {
		return []commonpb.ConversionStatus{
			commonpb.ConversionStatus_CONVERSION_STATUS_PENDING,
			commonpb.ConversionStatus_CONVERSION_STATUS_QUEUED,
		}, nil
	}

	out := make([]commonpb.ConversionStatus, 0, len(input))
	seen := make(map[commonpb.ConversionStatus]struct{}, len(input))
	for _, item := range input {
		var value commonpb.ConversionStatus
		switch strings.ToLower(strings.TrimSpace(item)) {
		case "pending":
			value = commonpb.ConversionStatus_CONVERSION_STATUS_PENDING
		case "queued":
			value = commonpb.ConversionStatus_CONVERSION_STATUS_QUEUED
		case "converting":
			value = commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING
		case "completed":
			value = commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED
		case "failed":
			value = commonpb.ConversionStatus_CONVERSION_STATUS_FAILED
		case "skipped":
			value = commonpb.ConversionStatus_CONVERSION_STATUS_SKIPPED
		default:
			return nil, fmt.Errorf("invalid conversion status: %q", item)
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}

	if len(out) == 0 {
		return nil, fmt.Errorf("at least one conversion status is required")
	}
	return out, nil
}

func (r *MediaRepository) MarkConversionQueued(ctx context.Context, rctx requestcontext.RequestContext, candidate conversioncandidate.Candidate) error {
	if r.client == nil || r.client.Media == nil {
		return fmt.Errorf("media client is required")
	}

	statusValue := commonpb.ConversionStatus_CONVERSION_STATUS_QUEUED
	expectedStatus := commonpb.ConversionStatus_CONVERSION_STATUS_PENDING
	generation := candidate.ConversionGeneration
	switch strings.ToLower(strings.TrimSpace(candidate.MediaType)) {
	case mediaTypeRecording:
		resp, err := r.client.Media.UpdateRecording(ctx, &mediapb.UpdateRecordingRequest{
			Context:                      grpcdbshared.ToCommonRequestContext(rctx),
			RecordingId:                  candidate.MediaID,
			ConversionStatus:             &statusValue,
			ExpectedConversionStatus:     &expectedStatus,
			ExpectedConversionGeneration: &generation,
		})
		if err != nil {
			return grpcdbshared.MapGRPCError(err)
		}
		if !resp.GetUpdated() {
			return fmt.Errorf("recording conversion queue update was not applied: %w", repositorycommon.ErrConflict)
		}
		return nil
	case mediaTypeReplay:
		resp, err := r.client.Media.UpdateReplaySession(ctx, &mediapb.UpdateReplaySessionRequest{
			Context:                      grpcdbshared.ToCommonRequestContext(rctx),
			ReplaySessionId:              candidate.MediaID,
			ConversionStatus:             &statusValue,
			ExpectedConversionStatus:     &expectedStatus,
			ExpectedConversionGeneration: &generation,
		})
		if err != nil {
			return grpcdbshared.MapGRPCError(err)
		}
		if !resp.GetUpdated() {
			return fmt.Errorf("replay conversion queue update was not applied: %w", repositorycommon.ErrConflict)
		}
		return nil
	default:
		return fmt.Errorf("invalid media type: %q", candidate.MediaType)
	}
}

func conversionStatusString(status commonpb.ConversionStatus) string {
	switch status {
	case commonpb.ConversionStatus_CONVERSION_STATUS_PENDING:
		return "pending"
	case commonpb.ConversionStatus_CONVERSION_STATUS_QUEUED:
		return "queued"
	case commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING:
		return "converting"
	case commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED:
		return "completed"
	case commonpb.ConversionStatus_CONVERSION_STATUS_FAILED:
		return "failed"
	case commonpb.ConversionStatus_CONVERSION_STATUS_SKIPPED:
		return "skipped"
	default:
		return ""
	}
}

func (r *MediaRepository) ListExpired(ctx context.Context, rctx requestcontext.RequestContext, referenceTime time.Time, defaultRetentionDays uint32, limit uint32) ([]cleanupcandidate.Candidate, error) {
	if r.client == nil || r.client.Media == nil {
		return nil, fmt.Errorf("media client is required")
	}

	limit = normalizeLimit(limit)
	createdBefore := referenceTime.AddDate(0, 0, -int(defaultRetentionDays))
	convStatuses := []commonpb.ConversionStatus{
		commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED,
		commonpb.ConversionStatus_CONVERSION_STATUS_FAILED,
		commonpb.ConversionStatus_CONVERSION_STATUS_SKIPPED,
	}

	recResp, err := r.client.Media.ListExpiredRecordings(ctx, &mediapb.ListExpiredRecordingsRequest{
		Context:              grpcdbshared.ToCommonRequestContext(rctx),
		CreatedBefore:        timestamppb.New(createdBefore.UTC()),
		ReferenceTime:        timestamppb.New(referenceTime.UTC()),
		DefaultRetentionDays: defaultRetentionDays,
		Statuses:             []commonpb.RecordingStatus{commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED, commonpb.RecordingStatus_RECORDING_STATUS_FAILED},
		ConversionStatuses:   convStatuses,
		Limit:                limit,
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}
	recordings := make([]cleanupcandidate.Candidate, 0, len(recResp.GetItems()))
	for _, item := range recResp.GetItems() {
		recordings = append(recordings, cleanupcandidate.Candidate{
			MediaType:        mediaTypeRecording,
			MediaID:          item.GetId(),
			OriginalFilePath: strings.TrimSpace(item.GetFilePath()),
			Mp4FilePath:      strings.TrimSpace(item.GetMp4FilePath()),
		}.Normalize())
	}

	repResp, err := r.client.Media.ListExpiredReplaySessions(ctx, &mediapb.ListExpiredReplaySessionsRequest{
		Context:            grpcdbshared.ToCommonRequestContext(rctx),
		CreatedBefore:      timestamppb.New(createdBefore.UTC()),
		Statuses:           []commonpb.ReplayStatus{commonpb.ReplayStatus_REPLAY_STATUS_COMPLETED, commonpb.ReplayStatus_REPLAY_STATUS_FAILED},
		ConversionStatuses: convStatuses,
		Limit:              limit,
	})
	if err != nil {
		return nil, grpcdbshared.MapGRPCError(err)
	}
	replays := make([]cleanupcandidate.Candidate, 0, len(repResp.GetItems()))
	for _, item := range repResp.GetItems() {
		replays = append(replays, cleanupcandidate.Candidate{
			MediaType:        mediaTypeReplay,
			MediaID:          item.GetId(),
			OriginalFilePath: strings.TrimSpace(item.GetFilePath()),
			Mp4FilePath:      strings.TrimSpace(item.GetMp4FilePath()),
		}.Normalize())
	}

	return interleaveLimited(limit, recordings, replays), nil
}

func (r *MediaRepository) DeleteMedia(ctx context.Context, rctx requestcontext.RequestContext, mediaType string, mediaID uint64) error {
	if r.client == nil || r.client.Media == nil {
		return fmt.Errorf("media client is required")
	}

	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case mediaTypeRecording:
		_, err := r.client.Media.DeleteRecording(ctx, &mediapb.DeleteRecordingRequest{
			Context:     grpcdbshared.ToCommonRequestContext(rctx),
			RecordingId: mediaID,
		})
		return grpcdbshared.MapGRPCError(err)
	case mediaTypeReplay:
		_, err := r.client.Media.DeleteReplaySession(ctx, &mediapb.DeleteReplaySessionRequest{
			Context:         grpcdbshared.ToCommonRequestContext(rctx),
			ReplaySessionId: mediaID,
		})
		return grpcdbshared.MapGRPCError(err)
	default:
		return fmt.Errorf("invalid media type: %q", mediaType)
	}
}

func mapPeriodRecording(item *mediapb.PeriodRecording) periodrecordingentity.PeriodRecording {
	if item == nil {
		return periodrecordingentity.PeriodRecording{}
	}
	return periodrecordingentity.PeriodRecording{
		ID:              item.GetId(),
		DvrID:           item.GetDvrId(),
		CameraID:        item.GetCameraId(),
		UserID:          item.GetUserId(),
		StartTime:       grpcdbshared.TsToTime(item.GetStartTime()),
		EndTime:         grpcdbshared.TsToTime(item.GetEndTime()),
		ReleaseAt:       grpcdbshared.TsToTime(item.GetReleaseAt()),
		Status:          fromPeriodRecordingStatus(item.GetStatus()),
		StatusMessage:   strings.TrimSpace(item.GetStatusMessage()),
		ReplaySessionID: item.GetReplaySessionId(),
	}.Normalize()
}

func toReplayStatus(status string) (commonpb.ReplayStatus, error) {
	switch status {
	case "pending":
		return commonpb.ReplayStatus_REPLAY_STATUS_PENDING, nil
	case "downloading":
		return commonpb.ReplayStatus_REPLAY_STATUS_DOWNLOADING, nil
	case "completed":
		return commonpb.ReplayStatus_REPLAY_STATUS_COMPLETED, nil
	case "failed":
		return commonpb.ReplayStatus_REPLAY_STATUS_FAILED, nil
	default:
		return commonpb.ReplayStatus_REPLAY_STATUS_UNSPECIFIED, fmt.Errorf("invalid replay status: %q", status)
	}
}

func toPeriodRecordingStatus(status string) (mediapb.PeriodRecordingStatus, error) {
	switch status {
	case "pending":
		return mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_PENDING, nil
	case "scheduled":
		return mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_SCHEDULED, nil
	case "processing":
		return mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_PROCESSING, nil
	case "completed":
		return mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_COMPLETED, nil
	case "failed":
		return mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_FAILED, nil
	case "canceled":
		return mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_CANCELED, nil
	default:
		return mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_UNSPECIFIED, fmt.Errorf("invalid period recording status: %q", status)
	}
}

func fromPeriodRecordingStatus(status mediapb.PeriodRecordingStatus) string {
	switch status {
	case mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_PENDING:
		return "pending"
	case mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_SCHEDULED:
		return "scheduled"
	case mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_PROCESSING:
		return "processing"
	case mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_COMPLETED:
		return "completed"
	case mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_FAILED:
		return "failed"
	case mediapb.PeriodRecordingStatus_PERIOD_RECORDING_STATUS_CANCELED:
		return "canceled"
	default:
		return ""
	}
}

func normalizeLimit(limit uint32) uint32 {
	return schedulersvc.NormalizeBatchLimit(limit)
}

func optionalUint64(value uint64) *uint64 {
	if value == 0 {
		return nil
	}
	return &value
}

func optionalUint32(value uint32) *uint32 {
	if value == 0 {
		return nil
	}
	return &value
}

func interleaveLimited[T any](limit uint32, groups ...[]T) []T {
	target := int(normalizeLimit(limit))
	capacity := 0
	for _, group := range groups {
		capacity += min(target-capacity, len(group))
	}
	out := make([]T, 0, capacity)
	if capacity == 0 {
		return out
	}
	indexes := make([]int, len(groups))

	for len(out) < target {
		appended := false
		for i, group := range groups {
			if indexes[i] >= len(group) {
				continue
			}
			out = append(out, group[indexes[i]])
			indexes[i]++
			appended = true
			if len(out) >= target {
				break
			}
		}
		if !appended {
			break
		}
	}

	return out
}

var _ schedulerrepo.MediaRepository = (*MediaRepository)(nil)
