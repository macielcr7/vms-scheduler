package retention_cleanup

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
)

func TestRetentionCollectsBoundedSupersededArtifactsUnderReservation(t *testing.T) {
	row := retentionRow("recording", 8)
	row.ConversionStatus = "completed"
	row.ConversionGeneration = 5
	row.media.OriginalFilePath = "recordings/recording_8.dav"
	row.media.Mp4FilePath = "recordings/.conversion/5/recording_8.mp4"
	repo := &fakeRetentionRepository{rows: []*fakeRetentionRow{row}, now: time.Now()}
	store := &fakeCleanupStore{exists: map[string]bool{
		row.media.OriginalFilePath: true, row.media.Mp4FilePath: true,
		"recordings/recording_8.mp4":               true,
		"recordings/.conversion/2/recording_8.mp4": true,
		"recordings/.conversion/3/recording_8.mp4": true,
		"recordings/.conversion/4/recording_8.mp4": true,
		"recordings/.conversion/6/recording_8.mp4": true,
	}, beforeDelete: func(string) error {
		if row.Attempt == 0 {
			t.Error("storage touched without reservation")
		}
		return nil
	}}
	u := RunRetentionCleanup{System: fakeConfigRepo{}, Media: repo, FileStore: store}
	out, err := u.Execute(context.Background(), RunInput{})
	if err != nil || out.Deleted != 1 || !row.deleted {
		t.Fatalf("output=%+v err=%v", out, err)
	}
	want := []string{"recordings/.conversion/4/recording_8.mp4", "recordings/.conversion/3/recording_8.mp4", row.media.Mp4FilePath, row.media.OriginalFilePath}
	if !reflect.DeepEqual(store.deletions, want) {
		t.Fatalf("deletions=%v want=%v", store.deletions, want)
	}
	for _, retained := range []string{"recordings/recording_8.mp4", "recordings/.conversion/2/recording_8.mp4", "recordings/.conversion/6/recording_8.mp4"} {
		if !store.exists[retained] {
			t.Fatalf("unexpected deletion: %s", retained)
		}
	}
}

func TestRetentionKeepsWinnerAndOriginalWhenOrphanDeleteFails(t *testing.T) {
	row := retentionRow("replay", 4)
	row.ConversionStatus, row.ConversionGeneration = "completed", 3
	row.media.OriginalFilePath = "replays/replay_4.dav"
	row.media.Mp4FilePath = "replays/.conversion/3/replay_4.mp4"
	orphan := "replays/.conversion/2/replay_4.mp4"
	backendErr := errors.New("storage unavailable")
	repo := &fakeRetentionRepository{rows: []*fakeRetentionRow{row}}
	store := &fakeCleanupStore{exists: map[string]bool{row.media.OriginalFilePath: true, row.media.Mp4FilePath: true, orphan: true}, beforeDelete: func(file string) error {
		if file == orphan {
			return backendErr
		}
		return nil
	}}
	u := RunRetentionCleanup{System: fakeConfigRepo{}, Media: repo, FileStore: store}
	out, err := u.Execute(context.Background(), RunInput{})
	if !errors.Is(err, backendErr) || out.Failed != 1 || row.deleted || !store.exists[row.media.OriginalFilePath] || !store.exists[row.media.Mp4FilePath] {
		t.Fatalf("output=%+v err=%v row=%+v files=%v", out, err, row, store.exists)
	}
}

func TestSupersededGenerationPathsRequiresMatchingWinnerAndSource(t *testing.T) {
	base := schedulerrepo.RetentionCandidate{MediaType: "recording", MediaID: 8, ConversionStatus: "completed", ConversionGeneration: 5}
	media := cleanupcandidate.Candidate{MediaType: "recording", MediaID: 8, OriginalFilePath: "recordings/a.dav", Mp4FilePath: "recordings/.conversion/5/a.mp4"}
	cases := []struct {
		name      string
		candidate schedulerrepo.RetentionCandidate
		media     cleanupcandidate.Candidate
	}{
		{"legacy", base, cleanupcandidate.Candidate{MediaType: "recording", MediaID: 8, OriginalFilePath: "recordings/a.dav", Mp4FilePath: "recordings/a.mp4"}},
		{"different source", base, cleanupcandidate.Candidate{MediaType: "recording", MediaID: 8, OriginalFilePath: "recordings/other.dav", Mp4FilePath: media.Mp4FilePath}},
		{"different media", base, cleanupcandidate.Candidate{MediaType: "recording", MediaID: 9, OriginalFilePath: media.OriginalFilePath, Mp4FilePath: media.Mp4FilePath}},
		{"wrong generation", base, cleanupcandidate.Candidate{MediaType: "recording", MediaID: 8, OriginalFilePath: media.OriginalFilePath, Mp4FilePath: "recordings/.conversion/6/a.mp4"}},
		{"path escape", base, cleanupcandidate.Candidate{MediaType: "recording", MediaID: 8, OriginalFilePath: "../a.dav", Mp4FilePath: "../.conversion/5/a.mp4"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := supersededGenerationPaths(tc.candidate, tc.media); len(got) != 0 {
				t.Fatalf("unexpected candidates: %v", got)
			}
		})
	}
	failed := base
	failed.ConversionStatus = "failed"
	if got := supersededGenerationPaths(failed, media); len(got) != 0 {
		t.Fatalf("failed conversion: %v", got)
	}
}

func TestRetentionStaleCandidateCannotTouchStorageAfterConcurrentRetry(t *testing.T) {
	row := retentionRow("recording", 8)
	repo := &fakeRetentionRepository{
		rows: []*fakeRetentionRow{row},
		beforeReserve: func() {
			row.ConversionStatus = "queued"
			row.ConversionGeneration++
		},
	}
	store := &fakeCleanupStore{}
	useCase := RunRetentionCleanup{System: fakeConfigRepo{}, Media: repo, FileStore: store}
	out, err := useCase.Execute(context.Background(), RunInput{})
	if err != nil || out.Scanned != 1 || out.Deleted != 0 || store.probes != 0 || len(store.deletions) != 0 || row.deleted {
		t.Fatalf("retry won: output=%+v err=%v storage=%+v row=%+v", out, err, store, row)
	}
}

func TestRetentionResumesAfterOnlyOneFileWasRemoved(t *testing.T) {
	row := retentionRow("replay", 2)
	repo := &fakeRetentionRepository{rows: []*fakeRetentionRow{row}, now: time.Now()}
	deleteErr := errors.New("original file backend unavailable")
	store := &fakeCleanupStore{
		exists: map[string]bool{row.media.OriginalFilePath: true, row.media.Mp4FilePath: true},
		beforeDelete: func(path string) error {
			repo.mu.Lock()
			defer repo.mu.Unlock()
			if row.Attempt == 0 {
				t.Error("storage deletion happened before durable reservation")
			}
			if path == row.media.OriginalFilePath && row.Attempt == 1 {
				return deleteErr
			}
			return nil
		},
	}
	useCase := RunRetentionCleanup{System: fakeConfigRepo{}, Media: repo, FileStore: store}
	out, err := useCase.Execute(context.Background(), RunInput{})
	if !errors.Is(err, deleteErr) || out.Failed != 1 || row.deleted || row.Attempt != 1 || store.exists[row.media.Mp4FilePath] || !store.exists[row.media.OriginalFilePath] {
		t.Fatalf("partial deletion: output=%+v err=%v row=%+v paths=%+v", out, err, row, store.exists)
	}

	// A new job starts on another pod after the reservation lease expires.
	repo.now = repo.now.Add(time.Minute)
	next := RunRetentionCleanup{System: fakeConfigRepo{}, Media: repo, FileStore: store}
	out, err = next.Execute(context.Background(), RunInput{})
	if err != nil || out.Deleted != 1 || !row.deleted || row.Attempt != 2 || store.exists[row.media.OriginalFilePath] {
		t.Fatalf("resumed deletion: output=%+v err=%v row=%+v", out, err, row)
	}
	if len(store.deletions) != 3 || store.deletions[2] != row.media.OriginalFilePath {
		t.Fatalf("resumed deletion wasted an operation: %v", store.deletions)
	}
}

func TestRetentionPagesThroughMoreThanOneHundredDespitePersistentError(t *testing.T) {
	var rows []*fakeRetentionRow
	files := make(map[string]bool)
	for _, kind := range []string{"recording", "replay"} {
		for id := uint64(1); id <= 103; id++ {
			row := retentionRow(kind, id)
			rows = append(rows, row)
			files[row.media.OriginalFilePath] = true
		}
	}
	broken := rows[0]
	deleteErr := errors.New("delete never succeeds")
	repo := &fakeRetentionRepository{now: time.Now(), rows: rows}
	store := &fakeCleanupStore{exists: files, beforeDelete: func(path string) error {
		if path == broken.media.OriginalFilePath {
			return deleteErr
		}
		return nil
	}}
	useCase := RunRetentionCleanup{System: fakeConfigRepo{}, Media: repo, FileStore: store, BatchLimit: 100}
	out, err := useCase.Execute(context.Background(), RunInput{})
	if !errors.Is(err, deleteErr) || out.Scanned != 206 || out.Deleted != 205 || out.Failed != 1 || !out.BacklogObserved || out.OldestBacklogAgeSeconds != 120 {
		t.Fatalf("backlog: output=%+v err=%v", out, err)
	}
	if broken.deleted || broken.Attempt != 1 {
		t.Fatalf("failed row lost or retried during the same tick: %+v", broken)
	}
}

func TestRetentionCursorReachesAnEarlierIDAfterOverdueMedia(t *testing.T) {
	resumed := retentionRow("recording", 1)
	resumed.Attempt = 1
	resumed.ReadyAtUnixSeconds = 20
	overdue := retentionRow("recording", 2)
	overdue.ReadyAtUnixSeconds = 10

	store := &fakeCleanupStore{exists: map[string]bool{
		resumed.media.OriginalFilePath: true,
		overdue.media.OriginalFilePath: true,
	}}
	useCase := RunRetentionCleanup{
		System: fakeConfigRepo{}, Media: &fakeRetentionRepository{rows: []*fakeRetentionRow{resumed, overdue}},
		FileStore: store, BatchLimit: 1,
	}
	out, err := useCase.Execute(context.Background(), RunInput{})
	if err != nil || out.Deleted != 2 || len(store.deletions) != 2 ||
		store.deletions[0] != overdue.media.OriginalFilePath || store.deletions[1] != resumed.media.OriginalFilePath {
		t.Fatalf("expected overdue media before resumed removal: output=%+v err=%v deletions=%v", out, err, store.deletions)
	}
}

func TestRetentionEmitsMediaMissingAlertOnFirstAttempt(t *testing.T) {
	row := retentionRow("recording", 88)
	repo := &fakeRetentionRepository{rows: []*fakeRetentionRow{row}}
	alerts := &fakeCleanupAlertRepo{}
	useCase := RunRetentionCleanup{System: fakeConfigRepo{}, Media: repo, Alerts: alerts, FileStore: &fakeCleanupStore{}}
	out, err := useCase.Execute(context.Background(), RunInput{})
	if err != nil || out.Warnings != 1 || !row.deleted || alerts.input == nil || alerts.input.AlertType != "MEDIA_MISSING" {
		t.Fatalf("missing files: output=%+v err=%v alert=%+v row=%+v", out, err, alerts.input, row)
	}
}

func TestRetentionStopsBusinessEffectsAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	row := retentionRow("recording", 8)
	repo := &fakeRetentionRepository{rows: []*fakeRetentionRow{row}}
	store := &fakeCleanupStore{
		exists:       map[string]bool{row.media.OriginalFilePath: true, row.media.Mp4FilePath: true},
		beforeDelete: func(string) error { cancel(); return nil },
	}
	useCase := RunRetentionCleanup{System: fakeConfigRepo{}, Media: repo, FileStore: store}
	out, err := useCase.Execute(ctx, RunInput{})
	if !errors.Is(err, context.Canceled) || row.deleted || len(store.deletions) != 1 || !store.exists[row.media.OriginalFilePath] || out.Deleted != 0 {
		t.Fatalf("cancelled retention: output=%+v err=%v effects=%+v row=%+v", out, err, store.deletions, row)
	}
}

type fakeConfigRepo struct{}

func (fakeConfigRepo) GetValue(_ context.Context, _ requestcontext.RequestContext, key string) (string, error) {
	switch key {
	case keyAutoCleanup:
		return "true", nil
	case keyRetentionDays:
		return "30", nil
	default:
		return "", nil
	}
}

type fakeRetentionRow struct {
	schedulerrepo.RetentionCandidate
	media      cleanupcandidate.Candidate
	deleted    bool
	fenceUntil time.Time
}

func retentionRow(kind string, id uint64) *fakeRetentionRow {
	path := fmt.Sprintf("%s/%d", kind, id)
	return &fakeRetentionRow{
		RetentionCandidate: schedulerrepo.RetentionCandidate{MediaType: kind, MediaID: id, ConversionStatus: "failed", ConversionGeneration: 3},
		media:              cleanupcandidate.Candidate{MediaType: kind, MediaID: id, OriginalFilePath: path + ".dav", Mp4FilePath: path + ".mp4"},
	}
}

type fakeRetentionRepository struct {
	mu            sync.Mutex
	rows          []*fakeRetentionRow
	now           time.Time
	beforeReserve func()
}

func (f *fakeRetentionRepository) ListRetentionCandidates(_ context.Context, _ requestcontext.RequestContext, kind string, _ uint32, after schedulerrepo.MediaMaintenanceCursor, limit uint32) (schedulerrepo.MediaMaintenancePage[schedulerrepo.RetentionCandidate], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var page schedulerrepo.MediaMaintenancePage[schedulerrepo.RetentionCandidate]
	for _, row := range f.rows {
		if row.MediaType != kind || row.deleted {
			continue
		}
		page.OldestBacklogAgeSeconds = 120
		isAfter := row.ReadyAtUnixSeconds > after.ReadyAtUnixSeconds ||
			(row.ReadyAtUnixSeconds == after.ReadyAtUnixSeconds && row.MediaID > after.MediaID)
		if isAfter && !row.fenceUntil.After(f.now) {
			page.Items = append(page.Items, row.RetentionCandidate)
		}
	}
	sort.Slice(page.Items, func(i, j int) bool {
		first, second := page.Items[i], page.Items[j]
		if first.ReadyAtUnixSeconds == second.ReadyAtUnixSeconds {
			return first.MediaID < second.MediaID
		}
		return first.ReadyAtUnixSeconds < second.ReadyAtUnixSeconds
	})
	page.Items = page.Items[:min(len(page.Items), int(limit))]
	return page, nil
}

func (f *fakeRetentionRepository) ReserveRetention(_ context.Context, _ requestcontext.RequestContext, candidate schedulerrepo.RetentionCandidate, _ uint32) (schedulerrepo.RetentionReservation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beforeReserve != nil {
		f.beforeReserve()
	}
	for _, row := range f.rows {
		if row.RetentionCandidate != candidate || row.deleted || row.fenceUntil.After(f.now) {
			continue
		}
		row.Attempt++
		row.fenceUntil = f.now.Add(time.Minute)
		return schedulerrepo.RetentionReservation{Media: row.media, Attempt: row.Attempt}, nil
	}
	return schedulerrepo.RetentionReservation{}, nil
}

func (f *fakeRetentionRepository) FinishRetention(_ context.Context, _ requestcontext.RequestContext, reservation schedulerrepo.RetentionReservation) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, row := range f.rows {
		if row.media == reservation.Media && !row.deleted && row.Attempt == reservation.Attempt && row.fenceUntil.After(f.now) {
			row.deleted = true
			return true, nil
		}
	}
	return false, nil
}

type fakeCleanupStore struct {
	mu           sync.Mutex
	exists       map[string]bool
	probes       int
	deletions    []string
	beforeDelete func(string) error
}

func (f *fakeCleanupStore) Exists(_ context.Context, relativePath string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.probes++
	return f.exists[relativePath], nil
}

func (f *fakeCleanupStore) Delete(_ context.Context, relativePath string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletions = append(f.deletions, relativePath)
	if f.beforeDelete != nil {
		if err := f.beforeDelete(relativePath); err != nil {
			return err
		}
	}
	delete(f.exists, relativePath)
	return nil
}

type fakeCleanupAlertRepo struct {
	input *systemrepo.UpsertAlertInput
}

func (f *fakeCleanupAlertRepo) Upsert(_ context.Context, _ requestcontext.RequestContext, input systemrepo.UpsertAlertInput) error {
	f.input = &input
	return nil
}
