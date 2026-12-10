package scheduler

import (
	"context"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	periodrecordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	recordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording"
	replaysessionentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/replay_session"
)

type CreateScheduledRecordingInput struct {
	DvrID           uint64
	CameraID        uint64
	UserID          uint64
	ScheduleID      uint64
	RetentionDays   uint32
	StartTime       time.Time
	EndTime         time.Time
	DurationSeconds uint32
}

type PeriodRecordingUpdateStatusPatch struct {
	Status          *string
	StatusMessage   *string
	ReplaySessionID *uint64
}

type MediaRepository interface {
	CreateScheduledRecording(ctx context.Context, rctx requestcontext.RequestContext, in CreateScheduledRecordingInput) (recordingentity.Recording, error)
	UpdateRecordingStatus(ctx context.Context, rctx requestcontext.RequestContext, recordingID uint64, status string) error
	CreateReplaySession(ctx context.Context, rctx requestcontext.RequestContext, dvrID, cameraID, userID uint64, start, end time.Time, filePath string) (replaysessionentity.ReplaySession, error)
	UpdateReplaySessionStatus(ctx context.Context, rctx requestcontext.RequestContext, replaySessionID uint64, status string, conversionError string) error
	ListPendingPeriodRecordings(ctx context.Context, rctx requestcontext.RequestContext, limit uint32) ([]periodrecordingentity.PeriodRecording, error)
	ListReleasedPeriodRecordings(ctx context.Context, rctx requestcontext.RequestContext, releaseBefore time.Time, limit uint32) ([]periodrecordingentity.PeriodRecording, error)
	GetPeriodRecording(ctx context.Context, rctx requestcontext.RequestContext, periodRecordingID uint64) (periodrecordingentity.PeriodRecording, error)
	UpdatePeriodRecordingStatus(ctx context.Context, rctx requestcontext.RequestContext, periodRecordingID uint64, patch PeriodRecordingUpdateStatusPatch) (bool, error)
	ListPendingConversion(ctx context.Context, rctx requestcontext.RequestContext, conversionStatuses []string, limit uint32) ([]conversioncandidate.Candidate, error)
	MarkConversionQueued(ctx context.Context, rctx requestcontext.RequestContext, candidate conversioncandidate.Candidate) error
	ListExpired(ctx context.Context, rctx requestcontext.RequestContext, referenceTime time.Time, defaultRetentionDays uint32, limit uint32) ([]cleanupcandidate.Candidate, error)
	DeleteMedia(ctx context.Context, rctx requestcontext.RequestContext, mediaType string, mediaID uint64) error
}
