package recording_coverage

import (
	"context"
	"errors"
	"testing"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
)

type coverageStub struct {
	calls    int
	limit    uint32
	grace    uint32
	recovery systemrepo.RecordingCoverageRecoveryOptions
	err      error
}

func (s *coverageStub) ReconcileRecordingCoverage(_ context.Context, _ requestcontext.RequestContext, limit, grace uint32, recovery systemrepo.RecordingCoverageRecoveryOptions) (systemrepo.RecordingCoverageReport, error) {
	s.calls++
	s.limit, s.grace = limit, grace
	s.recovery = recovery
	return systemrepo.RecordingCoverageReport{}, s.err
}

func TestRunRecordingCoverageBoundsAndNoRetry(t *testing.T) {
	for _, tc := range []struct{ limit, grace, want uint32 }{
		{0, 120, 100}, {1, 30, 1}, {37, 3600, 37}, {1000, 120, 100},
	} {
		repo := &coverageStub{err: errors.New("unavailable")}
		job := RunRecordingCoverage{Coverage: repo, BatchLimit: tc.limit, GraceSeconds: tc.grace}
		_, err := job.Execute(t.Context())
		if !errors.Is(err, repo.err) || repo.calls != 1 || repo.limit != tc.want || repo.grace != tc.grace {
			t.Fatalf("unexpected batch for %+v: %+v err=%v", tc, repo, err)
		}
	}
}

func TestRunRecordingCoveragePassesBoundedAutoRecovery(t *testing.T) {
	repo := &coverageStub{}
	job := RunRecordingCoverage{
		Coverage: repo, BatchLimit: 5, GraceSeconds: 45,
		AutoRecoveryLimit: 4, AutoRecoveryMaxSeconds: 900,
		AutoRecoveryCameraIDs: []uint64{17, 29},
	}
	if _, err := job.Execute(t.Context()); err != nil {
		t.Fatal(err)
	}
	if repo.calls != 1 || repo.recovery.Limit != 4 || repo.recovery.MaxSeconds != 900 || len(repo.recovery.CameraIDs) != 2 || repo.recovery.CameraIDs[0] != 17 || repo.recovery.CameraIDs[1] != 29 {
		t.Fatalf("unexpected recovery request: calls=%d recovery=%+v", repo.calls, repo.recovery)
	}
}

func TestRunRecordingCoverageFailsClosedOnInvalidAutoRecovery(t *testing.T) {
	for _, job := range []RunRecordingCoverage{
		{AutoRecoveryLimit: 17, AutoRecoveryMaxSeconds: 900},
		{AutoRecoveryLimit: 1, AutoRecoveryMaxSeconds: 0},
		{AutoRecoveryLimit: 1, AutoRecoveryMaxSeconds: 3601},
		{AutoRecoveryCameraIDs: []uint64{17, 17}},
		{AutoRecoveryCameraIDs: []uint64{0}},
	} {
		repo := &coverageStub{}
		job.Coverage = repo
		job.GraceSeconds = 120
		if _, err := job.Execute(t.Context()); err == nil || repo.calls != 0 {
			t.Fatalf("invalid recovery config reached repository: job=%+v calls=%d err=%v", job, repo.calls, err)
		}
	}
}

func TestRunRecordingCoverageRejectsInvalidGrace(t *testing.T) {
	repo := &coverageStub{}
	for _, grace := range []uint32{0, 29, 3601} {
		job := RunRecordingCoverage{Coverage: repo, GraceSeconds: grace}
		if _, err := job.Execute(t.Context()); err == nil || repo.calls != 0 {
			t.Fatalf("invalid grace %d dispatched", grace)
		}
	}
}
