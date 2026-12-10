package cron

import (
	"context"
	"sync"
	"testing"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
)

type observedJob struct {
	name   string
	status string
}

type fakeObserver struct {
	mu   sync.Mutex
	jobs []observedJob
}

func (f *fakeObserver) RecordJob(job, status string, _ time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs = append(f.jobs, observedJob{name: job, status: status})
}

func TestRuntimeObserver(t *testing.T) {
	observer := &fakeObserver{}
	done := make(chan struct{}, 1)
	runtime := NewRuntime(nil, 100*time.Millisecond, observer, Job{
		Name:     "due-schedules",
		Schedule: "@every 1s",
		Run: func(ctx context.Context) error {
			if appshared.CorrelationIDFromContext(ctx) == "" {
				t.Fatalf("expected correlation_id in job context")
			}
			select {
			case done <- struct{}{}:
			default:
			}
			return nil
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- runtime.Run(ctx)
	}()

	select {
	case <-done:
	case <-time.After(1200 * time.Millisecond):
		t.Fatalf("job did not run")
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Run() err=%v", err)
	}

	if len(observer.jobs) == 0 {
		t.Fatalf("expected observer to record job")
	}
	if observer.jobs[0].name != "due-schedules" || observer.jobs[0].status != "completed" {
		t.Fatalf("unexpected observer payload: %#v", observer.jobs[0])
	}
}

func TestRuntimeSkipOverlapPolicy(t *testing.T) {
	observer := &fakeObserver{}
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	runCount := 0

	runtime := NewRuntime(nil, 3*time.Second, observer, Job{
		Name:          "retention-cleanup",
		Schedule:      "@every 1s",
		OverlapPolicy: OverlapPolicySkip,
		Run: func(context.Context) error {
			runCount++
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
			return nil
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- runtime.Run(ctx)
	}()

	select {
	case <-started:
	case <-time.After(1200 * time.Millisecond):
		t.Fatalf("job did not start")
	}

	time.Sleep(1200 * time.Millisecond)
	close(release)
	time.Sleep(100 * time.Millisecond)
	cancel()

	if err := <-errCh; err != nil {
		t.Fatalf("Run() err=%v", err)
	}
	if runCount != 1 {
		t.Fatalf("runCount=%d want 1", runCount)
	}
	if !observerHasStatus(observer.jobs, "retention-cleanup", "skipped_overlap") {
		t.Fatalf("expected skipped_overlap status, got %#v", observer.jobs)
	}
}

func observerHasStatus(jobs []observedJob, name, status string) bool {
	for _, job := range jobs {
		if job.name == name && job.status == status {
			return true
		}
	}
	return false
}
