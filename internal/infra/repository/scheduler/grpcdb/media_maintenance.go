package grpcdb

import (
	"context"
	"fmt"
	"strings"
	"time"

	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (r *MediaRepository) ListConversionReconcileCandidates(ctx context.Context, rctx requestcontext.RequestContext, mediaType string, includePending bool, afterID uint64, limit uint32) (schedulerrepo.MediaMaintenancePage[schedulerrepo.ConversionReconcileCandidate], error) {
	var page schedulerrepo.MediaMaintenancePage[schedulerrepo.ConversionReconcileCandidate]
	if r.client == nil || r.client.Media == nil {
		return page, fmt.Errorf("media client is required")
	}
	resp, err := r.client.Media.ListConversionReconcileCandidates(ctx, &mediapb.ListConversionReconcileCandidatesRequest{
		Context:                 grpcdbshared.ToCommonRequestContext(rctx),
		Kind:                    maintenanceMediaKind(mediaType),
		IncludePending:          includePending,
		IncludeCompletedCleanup: true,
		AfterId:                 afterID,
		Limit:                   limit,
	})
	if err != nil {
		return page, grpcdbshared.MapGRPCError(err)
	}

	result := make([]schedulerrepo.ConversionReconcileCandidate, 0, len(resp.GetItems()))
	for _, item := range resp.GetItems() {
		observed := item.GetObservation()
		job := conversioncandidate.Candidate{
			MediaType:      mediaType,
			MediaID:        observed.GetMediaId(),
			SourceFilePath: strings.TrimSpace(item.GetSourceFilePath()),
			TargetFilePath: strings.TrimSpace(item.GetTargetFilePath()),
		}
		if job.SourceFilePath != "" {
			job, err = conversioncandidate.New(mediaType, job.MediaID, job.SourceFilePath, job.TargetFilePath)
			if err != nil {
				return page, err
			}
		}
		job.ConversionGeneration = observed.GetConversionGeneration()
		job.ConversionStatus = conversionStatusString(observed.GetConversionStatus())
		job.SourceFrameRate = item.GetSourceFrameRate()
		result = append(result, schedulerrepo.ConversionReconcileCandidate{
			Job:            job,
			StartedAt:      grpcdbshared.TsToTime(observed.GetConversionStartedAt()),
			LeaseExpiresAt: grpcdbshared.TsToTime(observed.GetConversionLeaseExpiresAt()),
		})
	}
	return schedulerrepo.MediaMaintenancePage[schedulerrepo.ConversionReconcileCandidate]{Items: result, OldestBacklogAgeSeconds: resp.GetOldestBacklogAgeSeconds()}, nil
}

func (r *MediaRepository) PrepareConversionReconcile(ctx context.Context, rctx requestcontext.RequestContext, candidate schedulerrepo.ConversionReconcileCandidate, queue bool) (uint64, bool, error) {
	if r.client == nil || r.client.Media == nil {
		return 0, false, fmt.Errorf("media client is required")
	}
	resp, err := r.client.Media.PrepareConversionReconcile(ctx, &mediapb.PrepareConversionReconcileRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx), Kind: maintenanceMediaKind(candidate.Job.MediaType),
		Observation: &mediapb.ConversionReconcileObservation{
			MediaId:                  candidate.Job.MediaID,
			ConversionStatus:         grpcdbshared.ToConversionStatus(candidate.Job.ConversionStatus),
			ConversionGeneration:     candidate.Job.ConversionGeneration,
			ConversionStartedAt:      optionalMaintenanceTime(candidate.StartedAt),
			ConversionLeaseExpiresAt: optionalMaintenanceTime(candidate.LeaseExpiresAt),
		},
		Queue: queue,
	})
	if err != nil {
		return 0, false, grpcdbshared.MapGRPCError(err)
	}
	return resp.GetConversionGeneration(), resp.GetApplied(), nil
}

func (r *MediaRepository) ListRetentionCandidates(ctx context.Context, rctx requestcontext.RequestContext, mediaType string, defaultRetentionDays uint32, after schedulerrepo.MediaMaintenanceCursor, limit uint32) (schedulerrepo.MediaMaintenancePage[schedulerrepo.RetentionCandidate], error) {
	var page schedulerrepo.MediaMaintenancePage[schedulerrepo.RetentionCandidate]
	if r.client == nil || r.client.Media == nil {
		return page, fmt.Errorf("media client is required")
	}
	resp, err := r.client.Media.ListRetentionCandidates(ctx, &mediapb.ListRetentionCandidatesRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx), Kind: maintenanceMediaKind(mediaType),
		DefaultRetentionDays: defaultRetentionDays, AfterId: after.MediaID, AfterReadyAtUnixSeconds: after.ReadyAtUnixSeconds, Limit: limit,
	})
	if err != nil {
		return page, grpcdbshared.MapGRPCError(err)
	}
	out := make([]schedulerrepo.RetentionCandidate, 0, len(resp.GetItems()))
	for _, item := range resp.GetItems() {
		out = append(out, schedulerrepo.RetentionCandidate{
			MediaType: mediaType, MediaID: item.GetMediaId(), ReadyAtUnixSeconds: item.GetReadyAtUnixSeconds(),
			ConversionStatus:     conversionStatusString(item.GetConversionStatus()),
			ConversionGeneration: item.GetConversionGeneration(), Attempt: item.GetAttempt(),
		})
	}
	return schedulerrepo.MediaMaintenancePage[schedulerrepo.RetentionCandidate]{Items: out, OldestBacklogAgeSeconds: resp.GetOldestBacklogAgeSeconds()}, nil
}

func (r *MediaRepository) ReserveRetention(ctx context.Context, rctx requestcontext.RequestContext, candidate schedulerrepo.RetentionCandidate, defaultRetentionDays uint32) (schedulerrepo.RetentionReservation, error) {
	if r.client == nil || r.client.Media == nil {
		return schedulerrepo.RetentionReservation{}, fmt.Errorf("media client is required")
	}
	resp, err := r.client.Media.ReserveRetention(ctx, &mediapb.ReserveRetentionRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx), Kind: maintenanceMediaKind(candidate.MediaType),
		DefaultRetentionDays: defaultRetentionDays,
		Candidate: &mediapb.RetentionCandidate{
			MediaId:              candidate.MediaID,
			ConversionStatus:     grpcdbshared.ToConversionStatus(candidate.ConversionStatus),
			ConversionGeneration: candidate.ConversionGeneration,
			Attempt:              candidate.Attempt,
		},
	})
	if err != nil {
		return schedulerrepo.RetentionReservation{}, grpcdbshared.MapGRPCError(err)
	}
	reservation := resp.GetReservation()
	return schedulerrepo.RetentionReservation{
		Attempt: reservation.GetAttempt(),
		Media: cleanupcandidate.Candidate{
			MediaType: candidate.MediaType, MediaID: candidate.MediaID,
			OriginalFilePath: reservation.GetOriginalFilePath(), Mp4FilePath: reservation.GetMp4FilePath(),
		}.Normalize(),
	}, nil
}

func (r *MediaRepository) FinishRetention(ctx context.Context, rctx requestcontext.RequestContext, reservation schedulerrepo.RetentionReservation) (bool, error) {
	if r.client == nil || r.client.Media == nil {
		return false, fmt.Errorf("media client is required")
	}
	resp, err := r.client.Media.FinishRetention(ctx, &mediapb.FinishRetentionRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx), Kind: maintenanceMediaKind(reservation.Media.MediaType),
		MediaId: reservation.Media.MediaID, Attempt: reservation.Attempt,
	})
	if err != nil {
		return false, grpcdbshared.MapGRPCError(err)
	}
	return resp.GetDeleted(), nil
}

func maintenanceMediaKind(mediaType string) mediapb.MaintenanceMediaKind {
	switch mediaType {
	case mediaTypeRecording:
		return mediapb.MaintenanceMediaKind_MAINTENANCE_MEDIA_KIND_RECORDING
	case mediaTypeReplay:
		return mediapb.MaintenanceMediaKind_MAINTENANCE_MEDIA_KIND_REPLAY
	default:
		return mediapb.MaintenanceMediaKind_MAINTENANCE_MEDIA_KIND_UNSPECIFIED
	}
}

func optionalMaintenanceTime(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}

var _ schedulerrepo.ConversionReconcileRepository = (*MediaRepository)(nil)
var _ schedulerrepo.RetentionRepository = (*MediaRepository)(nil)
