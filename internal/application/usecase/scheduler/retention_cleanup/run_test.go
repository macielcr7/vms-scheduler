package retention_cleanup

import (
	"context"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	periodrecordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	recordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording"
	replaysessionentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/replay_session"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
)

type fakeConfigRepo struct{}

func (f *fakeConfigRepo) GetValue(_ context.Context, _ requestcontext.RequestContext, key string) (string, error) {
	switch key {
	case keyAutoCleanup:
		return "true", nil
	case keyRetentionDays:
		return "30", nil
	default:
		return "", nil
	}
}

type fakeCleanupMediaRepo struct {
	items       []cleanupcandidate.Candidate
	deletedType string
	deletedID   uint64
}

func (f *fakeCleanupMediaRepo) CreateScheduledRecording(context.Context, requestcontext.RequestContext, schedulerrepo.CreateScheduledRecordingInput) (recordingentity.Recording, error) {
	return recordingentity.Recording{}, nil
}

func (f *fakeCleanupMediaRepo) UpdateRecordingStatus(context.Context, requestcontext.RequestContext, uint64, string) error {
	return nil
}

func (f *fakeCleanupMediaRepo) CreateReplaySession(context.Context, requestcontext.RequestContext, uint64, uint64, uint64, time.Time, time.Time, string) (replaysessionentity.ReplaySession, error) {
	return replaysessionentity.ReplaySession{}, nil
}

func (f *fakeCleanupMediaRepo) UpdateReplaySessionStatus(context.Context, requestcontext.RequestContext, uint64, string, string) error {
	return nil
}

func (f *fakeCleanupMediaRepo) ListReleasedPeriodRecordings(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return nil, nil
}

func (f *fakeCleanupMediaRepo) ListPendingPeriodRecordings(context.Context, requestcontext.RequestContext, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return nil, nil
}

func (f *fakeCleanupMediaRepo) GetPeriodRecording(context.Context, requestcontext.RequestContext, uint64) (periodrecordingentity.PeriodRecording, error) {
	return periodrecordingentity.PeriodRecording{}, nil
}

func (f *fakeCleanupMediaRepo) UpdatePeriodRecordingStatus(context.Context, requestcontext.RequestContext, uint64, schedulerrepo.PeriodRecordingUpdateStatusPatch) (bool, error) {
	return true, nil
}

func (f *fakeCleanupMediaRepo) ListPendingConversion(context.Context, requestcontext.RequestContext, []string, uint32) ([]conversioncandidate.Candidate, error) {
	return nil, nil
}

func (f *fakeCleanupMediaRepo) MarkConversionQueued(context.Context, requestcontext.RequestContext, conversioncandidate.Candidate) error {
	return nil
}

func (f *fakeCleanupMediaRepo) ListExpired(context.Context, requestcontext.RequestContext, time.Time, uint32, uint32) ([]cleanupcandidate.Candidate, error) {
	return f.items, nil
}

func (f *fakeCleanupMediaRepo) DeleteMedia(_ context.Context, _ requestcontext.RequestContext, mediaType string, mediaID uint64) error {
	f.deletedType = mediaType
	f.deletedID = mediaID
	return nil
}

type fakeCleanupFileStore struct {
	exists map[string]bool
}

func (f *fakeCleanupFileStore) Exists(_ context.Context, relativePath string) (bool, error) {
	return f.exists[relativePath], nil
}

func (f *fakeCleanupFileStore) Delete(context.Context, string) error {
	return nil
}

type fakeCleanupAlertRepo struct {
	input *systemrepo.UpsertAlertInput
}

func (f *fakeCleanupAlertRepo) Upsert(_ context.Context, _ requestcontext.RequestContext, input systemrepo.UpsertAlertInput) error {
	f.input = &input
	return nil
}

func TestRunRetentionCleanup_EmitsMediaMissingAlert(t *testing.T) {
	media := &fakeCleanupMediaRepo{
		items: []cleanupcandidate.Candidate{{
			MediaType:        "recording",
			MediaID:          88,
			OriginalFilePath: "recordings/88.dav",
			Mp4FilePath:      "recordings/88.mp4",
		}},
	}
	alerts := &fakeCleanupAlertRepo{}
	uc := RunRetentionCleanup{
		System:    &fakeConfigRepo{},
		Media:     media,
		Alerts:    alerts,
		FileStore: &fakeCleanupFileStore{exists: map[string]bool{}},
	}

	out, err := uc.Execute(context.Background(), RunInput{Now: time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if out.Warnings != 1 {
		t.Fatalf("warnings=%d want 1", out.Warnings)
	}
	if media.deletedType != "recording" || media.deletedID != 88 {
		t.Fatalf("unexpected delete target: %s %d", media.deletedType, media.deletedID)
	}
	if alerts.input == nil {
		t.Fatalf("expected alert emission")
	}
	if alerts.input.AlertType != "MEDIA_MISSING" {
		t.Fatalf("alert_type=%q want MEDIA_MISSING", alerts.input.AlertType)
	}
}
