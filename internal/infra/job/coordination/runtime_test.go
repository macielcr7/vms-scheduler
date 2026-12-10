package coordination

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type fakeComponent struct {
	mu      sync.Mutex
	runs    int
	started chan struct{}
}

func newFakeComponent() *fakeComponent {
	return &fakeComponent{started: make(chan struct{}, 8)}
}

func (f *fakeComponent) Name() string {
	return "fake"
}

func (f *fakeComponent) Run(ctx context.Context) error {
	f.mu.Lock()
	f.runs++
	f.mu.Unlock()
	f.started <- struct{}{}
	<-ctx.Done()
	return nil
}

type fakeObserver struct {
	mu          sync.Mutex
	leaders     map[string]bool
	transitions []string
}

func (o *fakeObserver) SetJobLeader(job string, leader bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.leaders == nil {
		o.leaders = make(map[string]bool)
	}
	o.leaders[job] = leader
}

func (o *fakeObserver) RecordLeadershipTransition(job, state string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.transitions = append(o.transitions, job+":"+state)
}

type fakeElection struct {
	mu    sync.Mutex
	runs  int
	onRun func(run int, ctx context.Context, onLeading func(context.Context) error) error
}

func (f *fakeElection) Run(ctx context.Context, onLeading func(context.Context) error) error {
	f.mu.Lock()
	f.runs++
	run := f.runs
	f.mu.Unlock()
	return f.onRun(run, ctx, onLeading)
}

func TestRuntimeStandaloneRunsInner(t *testing.T) {
	component := newFakeComponent()
	observer := &fakeObserver{}
	runtime := NewStandalone(slog.Default(), "all-jobs", component, observer)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runtime.Run(ctx)
	}()

	select {
	case <-component.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for standalone component start")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for standalone runtime stop")
	}

	if component.runs != 1 {
		t.Fatalf("expected 1 standalone run, got %d", component.runs)
	}
	if observer.leaders["all-jobs"] {
		t.Fatal("expected leader gauge to be false after shutdown")
	}
	if got := len(observer.transitions); got != 2 {
		t.Fatalf("expected 2 leadership transitions, got %d", got)
	}
}

func TestRuntimeReacquiresLeadership(t *testing.T) {
	component := newFakeComponent()
	observer := &fakeObserver{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	election := &fakeElection{
		onRun: func(run int, ctx context.Context, onLeading func(context.Context) error) error {
			leadCtx, leadCancel := context.WithCancel(ctx)
			defer leadCancel()
			errCh := make(chan error, 1)
			go func() {
				errCh <- onLeading(leadCtx)
			}()

			select {
			case <-component.started:
			case <-time.After(time.Second):
				t.Fatalf("timed out waiting for run %d start", run)
			}

			if run == 1 {
				leadCancel()
			} else {
				cancel()
			}

			select {
			case err := <-errCh:
				return err
			case <-time.After(time.Second):
				t.Fatalf("timed out waiting for run %d stop", run)
				return nil
			}
		},
	}

	runtime := NewLeader(slog.Default(), "due-schedules", component, election, observer, 10*time.Millisecond)
	if err := runtime.Run(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if component.runs != 2 {
		t.Fatalf("expected 2 leadership runs, got %d", component.runs)
	}
	if observer.leaders["due-schedules"] {
		t.Fatal("expected leader gauge to be false after shutdown")
	}
	if got := len(observer.transitions); got != 4 {
		t.Fatalf("expected 4 leadership transitions, got %d", got)
	}
}
