package conversion_reconcile

import (
	"context"
	"errors"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	periodrecordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	recordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording"
	replaysessionentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/replay_session"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	idempotencyrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/idempotency"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

type fakeMediaRepo struct {
	items     []conversioncandidate.Candidate
	statuses  []string
	limitUsed uint32
	marked    []conversioncandidate.Candidate
	markErr   error
}

func (f *fakeMediaRepo) CreateScheduledRecording(context.Context, requestcontext.RequestContext, schedulerrepo.CreateScheduledRecordingInput) (recordingentity.Recording, error) {
	return recordingentity.Recording{}, nil
}

func (f *fakeMediaRepo) UpdateRecordingStatus(context.Context, requestcontext.RequestContext, uint64, string) error {
	return nil
}

func (f *fakeMediaRepo) CreateReplaySession(context.Context, requestcontext.RequestContext, uint64, uint64, uint64, time.Time, time.Time, string) (replaysessionentity.ReplaySession, error) {
	return replaysessionentity.ReplaySession{}, nil
}

func (f *fakeMediaRepo) UpdateReplaySessionStatus(context.Context, requestcontext.RequestContext, uint64, string, string) error {
	return nil
}

func (f *fakeMediaRepo) ListReleasedPeriodRecordings(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return nil, nil
}

func (f *fakeMediaRepo) ListPendingPeriodRecordings(context.Context, requestcontext.RequestContext, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return nil, nil
}

func (f *fakeMediaRepo) GetPeriodRecording(context.Context, requestcontext.RequestContext, uint64) (periodrecordingentity.PeriodRecording, error) {
	return periodrecordingentity.PeriodRecording{}, nil
}

func (f *fakeMediaRepo) UpdatePeriodRecordingStatus(context.Context, requestcontext.RequestContext, uint64, schedulerrepo.PeriodRecordingUpdateStatusPatch) (bool, error) {
	return true, nil
}

func (f *fakeMediaRepo) ListPendingConversion(_ context.Context, _ requestcontext.RequestContext, conversionStatuses []string, limit uint32) ([]conversioncandidate.Candidate, error) {
	f.statuses = append([]string(nil), conversionStatuses...)
	f.limitUsed = limit
	return f.items, nil
}

func (f *fakeMediaRepo) MarkConversionQueued(_ context.Context, _ requestcontext.RequestContext, candidate conversioncandidate.Candidate) error {
	f.marked = append(f.marked, candidate)
	return f.markErr
}

func (f *fakeMediaRepo) ListExpired(context.Context, requestcontext.RequestContext, time.Time, uint32, uint32) ([]cleanupcandidate.Candidate, error) {
	return nil, nil
}

func (f *fakeMediaRepo) DeleteMedia(context.Context, requestcontext.RequestContext, string, uint64) error {
	return nil
}

type fakeIdempotency struct{}

func (f *fakeIdempotency) AcquireIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, string, uint32) (idempotencyrepo.AcquireStatus, map[string]any, error) {
	return idempotencyrepo.AcquireStatusAcquired, nil, nil
}

func (f *fakeIdempotency) CompleteIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, map[string]any) error {
	return nil
}

func (f *fakeIdempotency) FailIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, string) error {
	return nil
}

func (f *fakeIdempotency) ReleaseIdempotencyKey(context.Context, requestcontext.RequestContext, string, string, string) error {
	return nil
}

type fakeFileStore struct {
	exists map[string]bool
	err    error
}

func (f *fakeFileStore) Exists(_ context.Context, relativePath string) (bool, error) {
	if f.err != nil {
		return false, f.err
	}
	return f.exists[relativePath], nil
}

func (f *fakeFileStore) Delete(context.Context, string) error {
	return nil
}

type fakePublisher struct {
	err       error
	published []conversioncandidate.Candidate
}

func (f *fakePublisher) PublishConversion(_ context.Context, candidate conversioncandidate.Candidate) error {
	f.published = append(f.published, candidate)
	return f.err
}

func (f *fakePublisher) PublishDelayedPeriodRecording(context.Context, schedulersvc.PeriodRecordingJob) error {
	return nil
}

type fakeAlertRepo struct {
	input *systemrepo.UpsertAlertInput
}

func (f *fakeAlertRepo) Upsert(_ context.Context, _ requestcontext.RequestContext, input systemrepo.UpsertAlertInput) error {
	f.input = &input
	return nil
}

type fakeSystemRepo struct {
	value string
	err   error
}

func (f *fakeSystemRepo) GetValue(context.Context, requestcontext.RequestContext, string) (string, error) {
	return f.value, f.err
}

func TestReconcilePublishBeforeConditionalQueue(t *testing.T) {
	candidate, err := conversioncandidate.New("recording", 9, "recordings/9.dav", "")
	if err != nil {
		t.Fatal(err)
	}
	candidate.ConversionStatus, candidate.ConversionGeneration = "pending", 7
	media := &fakeMediaRepo{items: []conversioncandidate.Candidate{candidate}, markErr: repositorycommon.ErrConflict}
	publisher := &fakePublisher{}
	uc := RunConversionReconcile{Media: media, System: &fakeSystemRepo{}, FileStore: &fakeFileStore{exists: map[string]bool{candidate.SourceFilePath: true}}, Publisher: publisher, Idempotency: &fakeIdempotency{}}
	out, err := uc.Execute(context.Background(), RunInput{})
	if err != nil || out.Published != 1 || len(publisher.published) != 1 || len(media.marked) != 1 || media.marked[0].ConversionGeneration != 7 {
		t.Fatalf("publish/conditional queue: out=%+v err=%v published=%v marked=%v", out, err, publisher.published, media.marked)
	}
}

func TestReconcileFailureAndQueuedRedelivery(t *testing.T) {
	candidate, err := conversioncandidate.New("replay", 12, "replays/12.dav", "")
	if err != nil {
		t.Fatal(err)
	}
	candidate.ConversionStatus, candidate.ConversionGeneration = "queued", 8
	media := &fakeMediaRepo{items: []conversioncandidate.Candidate{candidate}}
	publisher := &fakePublisher{err: errors.New("publish failed")}
	uc := RunConversionReconcile{Media: media, System: &fakeSystemRepo{}, FileStore: &fakeFileStore{exists: map[string]bool{candidate.SourceFilePath: true}}, Publisher: publisher, Idempotency: &fakeIdempotency{}}
	if _, err := uc.Execute(context.Background(), RunInput{}); err == nil || len(media.marked) != 0 {
		t.Fatalf("failed publish: err=%v queue updates=%v", err, media.marked)
	}
	publisher.err = nil
	out, err := uc.Execute(context.Background(), RunInput{})
	if err != nil || out.Published != 1 || len(publisher.published) != 2 || len(media.marked) != 0 {
		t.Fatalf("redelivery: out=%+v err=%v updates=%v", out, err, media.marked)
	}
	next := candidate
	next.ConversionGeneration++
	if buildBucketKey(candidate, time.Now()) == buildBucketKey(next, time.Now()) {
		t.Fatal("a new generation reused the idempotency key")
	}
}

func TestRunConversionReconcile_EmitsMediaMissingAlert(t *testing.T) {
	candidate, err := conversioncandidate.New("recording", 91, "recordings/91.dav", "recordings/91.mp4")
	if err != nil {
		t.Fatalf("candidate: %v", err)
	}

	alerts := &fakeAlertRepo{}
	uc := RunConversionReconcile{
		Media:       &fakeMediaRepo{items: []conversioncandidate.Candidate{candidate}},
		System:      &fakeSystemRepo{value: "true"},
		FileStore:   &fakeFileStore{exists: map[string]bool{}},
		Publisher:   &fakePublisher{},
		Idempotency: &fakeIdempotency{},
		Alerts:      alerts,
	}

	out, err := uc.Execute(context.Background(), RunInput{Now: time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if out.Skipped != 1 {
		t.Fatalf("skipped=%d want 1", out.Skipped)
	}
	if alerts.input == nil {
		t.Fatalf("expected alert emission")
	}
	if alerts.input.AlertType != "MEDIA_MISSING" {
		t.Fatalf("alert_type=%q want MEDIA_MISSING", alerts.input.AlertType)
	}
}

func TestRunConversionReconcile_EmitsStorageWarningOnFileStoreError(t *testing.T) {
	candidate, err := conversioncandidate.New("recording", 91, "recordings/91.dav", "recordings/91.mp4")
	if err != nil {
		t.Fatalf("candidate: %v", err)
	}

	alerts := &fakeAlertRepo{}
	uc := RunConversionReconcile{
		Media:       &fakeMediaRepo{items: []conversioncandidate.Candidate{candidate}},
		System:      &fakeSystemRepo{value: "true"},
		FileStore:   &fakeFileStore{err: errors.New("disk unavailable")},
		Publisher:   &fakePublisher{},
		Idempotency: &fakeIdempotency{},
		Alerts:      alerts,
	}

	_, err = uc.Execute(context.Background(), RunInput{Now: time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC)})
	if err == nil {
		t.Fatalf("expected error")
	}
	if alerts.input == nil {
		t.Fatalf("expected alert emission")
	}
	if alerts.input.AlertType != "STORAGE_WARNING" {
		t.Fatalf("alert_type=%q want STORAGE_WARNING", alerts.input.AlertType)
	}
}

func TestRunConversionReconcile_UsesPendingAndQueuedWhenAutoConversionEnabled(t *testing.T) {
	candidate, err := conversioncandidate.New("recording", 91, "recordings/91.dav", "recordings/91.mp4")
	if err != nil {
		t.Fatalf("candidate: %v", err)
	}

	media := &fakeMediaRepo{items: []conversioncandidate.Candidate{candidate}}
	uc := RunConversionReconcile{
		Media:       media,
		System:      &fakeSystemRepo{value: "true"},
		FileStore:   &fakeFileStore{exists: map[string]bool{"recordings/91.dav": true}},
		Publisher:   &fakePublisher{},
		Idempotency: &fakeIdempotency{},
		BatchLimit:  25,
	}

	out, err := uc.Execute(context.Background(), RunInput{Now: time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if out.Published != 1 {
		t.Fatalf("published=%d want 1", out.Published)
	}
	if media.limitUsed != 25 {
		t.Fatalf("limit=%d want 25", media.limitUsed)
	}
	if got := media.statuses; len(got) != 2 || got[0] != "pending" || got[1] != "queued" {
		t.Fatalf("statuses=%v want [pending queued]", got)
	}
}

func TestRunConversionReconcile_UsesQueuedOnlyWhenAutoConversionDisabled(t *testing.T) {
	candidate, err := conversioncandidate.New("replay", 17, "replays/17.dav", "replays/17.mp4")
	if err != nil {
		t.Fatalf("candidate: %v", err)
	}

	media := &fakeMediaRepo{items: []conversioncandidate.Candidate{candidate}}
	uc := RunConversionReconcile{
		Media:       media,
		System:      &fakeSystemRepo{value: "false"},
		FileStore:   &fakeFileStore{exists: map[string]bool{"replays/17.dav": true}},
		Publisher:   &fakePublisher{},
		Idempotency: &fakeIdempotency{},
	}

	out, err := uc.Execute(context.Background(), RunInput{Now: time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if out.Published != 1 {
		t.Fatalf("published=%d want 1", out.Published)
	}
	if got := media.statuses; len(got) != 1 || got[0] != "queued" {
		t.Fatalf("statuses=%v want [queued]", got)
	}
}

func TestRunConversionReconcile_FailsOnInvalidAutoConversionConfig(t *testing.T) {
	uc := RunConversionReconcile{
		Media:       &fakeMediaRepo{},
		System:      &fakeSystemRepo{value: "maybe"},
		FileStore:   &fakeFileStore{},
		Publisher:   &fakePublisher{},
		Idempotency: &fakeIdempotency{},
	}

	_, err := uc.Execute(context.Background(), RunInput{Now: time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC)})
	if err == nil || err.Error() != "invalid media.auto_conversion_enabled: \"maybe\"" {
		t.Fatalf("err=%v", err)
	}
}
