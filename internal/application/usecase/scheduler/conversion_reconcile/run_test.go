package conversion_reconcile

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

func TestReconcileRecoversAnExpiredClaimAfterRedeliveryWasAcknowledged(t *testing.T) {
	now := time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC)
	current := conversionRow("recording", 9, "converting", 7)
	current.LeaseExpiresAt = now.Add(time.Minute)
	current.StartedAt = now.Add(-14 * time.Minute)
	media := &fakeMediaRepo{now: now, rows: []*fakeConversionRow{current}}
	publisher := &fakePublisher{publish: func(job conversioncandidate.Candidate) error {
		media.mu.Lock()
		defer media.mu.Unlock()
		if current.Job.ConversionStatus != "queued" || current.Job.ConversionGeneration != 8 || job.ConversionGeneration != 8 || !current.LeaseExpiresAt.IsZero() {
			t.Errorf("publish did not follow DB recovery: current=%+v job=%+v", current, job)
		}
		return nil
	}}
	useCase := RunConversionReconcile{
		Media: media, System: fakeSystemRepo{value: "false"},
		FileStore: fakeFileStore{existing: map[string]bool{current.Job.SourceFilePath: true}}, Publisher: publisher,
	}

	// The active claim is skipped while the dead worker's redelivery may have
	// AlreadyProcessing ACKed. Recovery does not depend on another delivery.
	out, err := useCase.Execute(context.Background(), RunInput{})
	if err != nil || out.Scanned != 0 || len(publisher.published) != 0 {
		t.Fatalf("active claim: output=%+v err=%v", out, err)
	}
	media.now = current.LeaseExpiresAt
	out, err = useCase.Execute(context.Background(), RunInput{})
	if err != nil || out.Published != 1 || len(publisher.published) != 1 {
		t.Fatalf("expired claim: output=%+v err=%v", out, err)
	}
}

func TestReconcileSkipsPublicationWhenClaimChangesAfterList(t *testing.T) {
	now := time.Now()
	current := conversionRow("recording", 1, "converting", 3)
	current.StartedAt, current.LeaseExpiresAt = now.Add(-time.Hour), now.Add(-time.Minute)
	media := &fakeMediaRepo{now: now, rows: []*fakeConversionRow{current}}
	publisher := &fakePublisher{}
	useCase := RunConversionReconcile{
		Media: media, System: fakeSystemRepo{},
		FileStore: fakeFileStore{exists: func(context.Context, string) (bool, error) {
			media.mu.Lock()
			defer media.mu.Unlock()
			current.Job.ConversionGeneration++
			current.StartedAt, current.LeaseExpiresAt = now, now.Add(15*time.Minute)
			return true, nil
		}},
		Publisher: publisher,
	}
	out, err := useCase.Execute(context.Background(), RunInput{})
	if err != nil || out.Skipped != 1 || len(publisher.published) != 0 {
		t.Fatalf("replaced claim: output=%+v err=%v published=%+v", out, err, publisher.published)
	}
}

func TestReconcileProgressesAcrossPagesAndDefersMissingFiles(t *testing.T) {
	probeErr := errors.New("storage unavailable for item")
	rows := []*fakeConversionRow{
		conversionRow("recording", 1, "pending", 0),
		conversionRow("recording", 2, "pending", 0),
		conversionRow("recording", 3, "queued", 4),
		conversionRow("replay", 1, "queued", 2),
	}
	media := &fakeMediaRepo{now: time.Now(), rows: rows}
	alerts := &fakeAlertRepo{}
	publisher := &fakePublisher{}
	var storageCalls sync.Map
	useCase := RunConversionReconcile{
		Media: media, System: fakeSystemRepo{value: "true"}, Publisher: publisher, Alerts: alerts, BatchLimit: 2,
		FileStore: fakeFileStore{exists: func(_ context.Context, path string) (bool, error) {
			if _, duplicate := storageCalls.LoadOrStore(path, true); duplicate {
				t.Errorf("probed %s more than once", path)
			}
			switch path {
			case rows[0].Job.SourceFilePath:
				return false, probeErr
			case rows[2].Job.SourceFilePath, rows[3].Job.SourceFilePath:
				return true, nil
			default:
				return false, nil
			}
		}},
	}
	out, err := useCase.Execute(context.Background(), RunInput{})
	if !errors.Is(err, probeErr) || out.Scanned != 4 || out.Failed != 1 || out.Skipped != 1 || out.Published != 2 {
		t.Fatalf("mixed backlog: output=%+v err=%v", out, err)
	}
	if !alerts.has("STORAGE_WARNING", 1) || !alerts.has("MEDIA_MISSING", 2) {
		t.Fatalf("alerts=%+v", alerts.inputs)
	}
	media.now = media.now.Add(time.Minute)
	out, err = useCase.Execute(context.Background(), RunInput{})
	if err != nil || out.Scanned != 0 || !out.BacklogObserved || out.OldestBacklogAgeSeconds == 0 {
		t.Fatalf("deferred rows must contribute to backlog age without repeated probes: output=%+v err=%v", out, err)
	}
}

func TestReconcileFailedPublishIsRetriedFromQueuedState(t *testing.T) {
	current := conversionRow("replay", 3, "pending", 0)
	media := &fakeMediaRepo{now: time.Now(), rows: []*fakeConversionRow{current}}
	publishErr := errors.New("publish failed")
	publisher := &fakePublisher{publish: func(conversioncandidate.Candidate) error { return publishErr }}
	useCase := RunConversionReconcile{
		Media: media, System: fakeSystemRepo{},
		FileStore: fakeFileStore{existing: map[string]bool{current.Job.SourceFilePath: true}}, Publisher: publisher,
	}
	if _, err := useCase.Execute(context.Background(), RunInput{}); !errors.Is(err, publishErr) || current.Job.ConversionStatus != "queued" {
		t.Fatalf("publish failed without durable retry: err=%v state=%s", err, current.Job.ConversionStatus)
	}
	useCase.System = fakeSystemRepo{value: "false"}
	publisher.publish = nil
	media.now = media.now.Add(5 * time.Minute)
	out, err := useCase.Execute(context.Background(), RunInput{})
	if err != nil || out.Published != 1 || len(publisher.published) != 2 {
		t.Fatalf("failed to republish admitted work with auto-conversion disabled: output=%+v err=%v", out, err)
	}
}

func TestReconcileRetriesCompletedCleanupAfterLostPublishResponse(t *testing.T) {
	current := conversionRow("replay", 7, "completed", 4)
	current.Job.SourceFrameRate = "12/1"
	current.Job.TargetFilePath = "replay/.conversion/4/7.mp4"
	media := &fakeMediaRepo{now: time.Now(), rows: []*fakeConversionRow{current}}
	lostResponse := errors.New("publish response lost")
	publisher := &fakePublisher{publish: func(job conversioncandidate.Candidate) error {
		if job != current.Job || job.ConversionStatus != "completed" || job.ConversionGeneration != 4 {
			t.Errorf("cleanup changed completed media or published stale metadata: current=%+v job=%+v", current.Job, job)
		}
		return lostResponse
	}}
	useCase := RunConversionReconcile{
		Media: media, System: fakeSystemRepo{value: "false"}, Publisher: publisher,
		FileStore: fakeFileStore{exists: func(context.Context, string) (bool, error) {
			t.Error("completed cleanup probed storage before publishing")
			return false, nil
		}},
	}
	if out, err := useCase.Execute(context.Background(), RunInput{}); !errors.Is(err, lostResponse) || out.Failed != 1 || len(publisher.published) != 1 {
		t.Fatalf("lost publish response: output=%+v err=%v", out, err)
	}
	if out, err := useCase.Execute(context.Background(), RunInput{}); err != nil || out.Scanned != 0 || len(publisher.published) != 1 {
		t.Fatalf("cleanup should wait for backoff: output=%+v err=%v", out, err)
	}
	publisher.publish = nil
	media.now = media.now.Add(5 * time.Minute)
	if out, err := useCase.Execute(context.Background(), RunInput{}); err != nil || out.Published != 1 || len(publisher.published) != 2 {
		t.Fatalf("retry completed cleanup: output=%+v err=%v", out, err)
	}
	if publisher.published[0] != publisher.published[1] || current.Job.ConversionStatus != "completed" || current.Job.ConversionGeneration != 4 {
		t.Fatalf("cleanup retry changed media: job=%+v publications=%+v", current.Job, publisher.published)
	}
}

func TestReconcileRejectsInvalidAutoConversionConfig(t *testing.T) {
	useCase := RunConversionReconcile{
		Media: &fakeMediaRepo{}, System: fakeSystemRepo{value: "maybe"},
		FileStore: fakeFileStore{}, Publisher: &fakePublisher{},
	}
	if _, err := useCase.Execute(context.Background(), RunInput{}); err == nil || err.Error() != "invalid media.auto_conversion_enabled: \"maybe\"" {
		t.Fatalf("err=%v", err)
	}
}

func TestReconcileHonorsCancellationBeforePublish(t *testing.T) {
	job := conversionRow("recording", 5, "pending", 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	media := &fakeMediaRepo{rows: []*fakeConversionRow{job}, afterPrepare: cancel}
	publisher := &fakePublisher{}
	useCase := RunConversionReconcile{
		Media: media, System: fakeSystemRepo{}, Publisher: publisher,
		FileStore: fakeFileStore{existing: map[string]bool{job.Job.SourceFilePath: true}},
	}
	_, err := useCase.Execute(ctx, RunInput{})
	if !errors.Is(err, context.Canceled) || job.Job.ConversionStatus != "queued" || len(publisher.published) != 0 {
		t.Fatalf("cancellation after prepare: err=%v job=%+v published=%+v", err, job, publisher.published)
	}
}

type fakeConversionRow struct {
	schedulerrepo.ConversionReconcileCandidate
	retryAt time.Time
}

func conversionRow(kind string, id uint64, status string, generation uint64) *fakeConversionRow {
	base := fmt.Sprintf("%s/%d", kind, id)
	job := conversioncandidate.Candidate{
		MediaType: kind, MediaID: id, ConversionStatus: status, ConversionGeneration: generation,
		SourceFilePath: base + ".dav", TargetFilePath: base + ".mp4",
	}
	return &fakeConversionRow{ConversionReconcileCandidate: schedulerrepo.ConversionReconcileCandidate{Job: job}}
}

type fakeMediaRepo struct {
	mu           sync.Mutex
	now          time.Time
	rows         []*fakeConversionRow
	afterPrepare func()
}

func (f *fakeMediaRepo) ListConversionReconcileCandidates(ctx context.Context, _ requestcontext.RequestContext, kind string, includePending bool, afterID uint64, limit uint32) (schedulerrepo.MediaMaintenancePage[schedulerrepo.ConversionReconcileCandidate], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var page schedulerrepo.MediaMaintenancePage[schedulerrepo.ConversionReconcileCandidate]
	for _, row := range f.rows {
		if row.Job.MediaType != kind {
			continue
		}
		switch row.Job.ConversionStatus {
		case "pending":
			if !includePending {
				continue
			}
		case "converting":
			if row.LeaseExpiresAt.After(f.now) {
				continue
			}
		}
		page.OldestBacklogAgeSeconds = 60
		if row.Job.MediaID > afterID && !row.retryAt.After(f.now) && len(page.Items) < int(limit) {
			page.Items = append(page.Items, row.ConversionReconcileCandidate)
		}
	}
	return page, ctx.Err()
}

func (f *fakeMediaRepo) PrepareConversionReconcile(_ context.Context, _ requestcontext.RequestContext, candidate schedulerrepo.ConversionReconcileCandidate, queue bool) (uint64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, row := range f.rows {
		if row.ConversionReconcileCandidate != candidate || row.retryAt.After(f.now) || row.LeaseExpiresAt.After(f.now) {
			continue
		}
		row.retryAt = f.now.Add(30 * time.Minute)
		if queue {
			if row.Job.ConversionStatus == "converting" {
				row.Job.ConversionGeneration++
				row.LeaseExpiresAt = time.Time{}
				row.StartedAt = time.Time{}
			}
			if row.Job.ConversionStatus != "completed" {
				row.Job.ConversionStatus = "queued"
			}
			row.retryAt = f.now.Add(5 * time.Minute)
		}
		if f.afterPrepare != nil {
			f.afterPrepare()
		}
		return row.Job.ConversionGeneration, true, nil
	}
	return 0, false, nil
}

type fakeFileStore struct {
	existing map[string]bool
	exists   func(context.Context, string) (bool, error)
}

func (f fakeFileStore) Exists(ctx context.Context, relativePath string) (bool, error) {
	if f.exists != nil {
		return f.exists(ctx, relativePath)
	}
	return f.existing[relativePath], nil
}

func (fakeFileStore) Delete(context.Context, string) error { return nil }

type fakePublisher struct {
	mu        sync.Mutex
	published []conversioncandidate.Candidate
	publish   func(conversioncandidate.Candidate) error
}

func (f *fakePublisher) PublishConversion(_ context.Context, candidate conversioncandidate.Candidate) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, candidate)
	if f.publish != nil {
		return f.publish(candidate)
	}
	return nil
}

func (*fakePublisher) PublishDelayedPeriodRecording(context.Context, schedulersvc.PeriodRecordingJob) error {
	return nil
}

type fakeAlertRepo struct {
	mu     sync.Mutex
	inputs []systemrepo.UpsertAlertInput
}

func (f *fakeAlertRepo) Upsert(_ context.Context, _ requestcontext.RequestContext, input systemrepo.UpsertAlertInput) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inputs = append(f.inputs, input)
	return nil
}

func (f *fakeAlertRepo) has(alertType string, id uint64) bool {
	for _, input := range f.inputs {
		if input.AlertType == alertType && input.ResourceID == id {
			return true
		}
	}
	return false
}

type fakeSystemRepo struct{ value string }

func (f fakeSystemRepo) GetValue(context.Context, requestcontext.RequestContext, string) (string, error) {
	if f.value == "" {
		return "", repositorycommon.ErrNotFound
	}
	return f.value, nil
}
