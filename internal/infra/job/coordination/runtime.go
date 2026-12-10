package coordination

import (
	"context"
	"log/slog"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
)

type Observer interface {
	SetJobLeader(job string, leader bool)
	RecordLeadershipTransition(job, state string)
}

type Election interface {
	Run(ctx context.Context, onLeading func(context.Context) error) error
}

type Runtime struct {
	logger         *slog.Logger
	name           string
	inner          appshared.RuntimeComponent
	election       Election
	observer       Observer
	reacquireDelay time.Duration
}

func NewStandalone(logger *slog.Logger, name string, inner appshared.RuntimeComponent, observer Observer) *Runtime {
	return &Runtime{
		logger:         useLogger(logger),
		name:           normalizeName(name),
		inner:          inner,
		observer:       observer,
		reacquireDelay: time.Second,
	}
}

func NewLeader(logger *slog.Logger, name string, inner appshared.RuntimeComponent, election Election, observer Observer, reacquireDelay time.Duration) *Runtime {
	if reacquireDelay <= 0 {
		reacquireDelay = time.Second
	}
	return &Runtime{
		logger:         useLogger(logger),
		name:           normalizeName(name),
		inner:          inner,
		election:       election,
		observer:       observer,
		reacquireDelay: reacquireDelay,
	}
}

func (r *Runtime) Name() string {
	return "job-coordination:" + r.name
}

func (r *Runtime) Run(ctx context.Context) error {
	if r.inner == nil {
		return nil
	}
	if r.election == nil {
		return r.runLeading(ctx)
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		err := r.election.Run(ctx, r.runLeading)
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}

		r.logger.Warn("scheduler leadership lost; waiting to reacquire", "event", "SCHEDULER_LEADERSHIP_LOST")
		timer := time.NewTimer(r.reacquireDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func (r *Runtime) runLeading(ctx context.Context) error {
	r.setLeader(true)
	r.recordTransition("started")
	r.logger.Info("scheduler job execution enabled", "event", "SCHEDULER_LEADERSHIP_STARTED", "job_scope", r.name)
	defer func() {
		r.setLeader(false)
		r.recordTransition("stopped")
		r.logger.Info("scheduler job execution disabled", "event", "SCHEDULER_LEADERSHIP_STOPPED", "job_scope", r.name)
	}()
	return r.inner.Run(ctx)
}

func (r *Runtime) setLeader(leader bool) {
	if r.observer != nil {
		r.observer.SetJobLeader(r.name, leader)
	}
}

func (r *Runtime) recordTransition(state string) {
	if r.observer != nil {
		r.observer.RecordLeadershipTransition(r.name, state)
	}
}

func useLogger(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		return slog.Default()
	}
	return logger
}

func normalizeName(name string) string {
	if name == "" {
		return "all-jobs"
	}
	return name
}

var _ appshared.RuntimeComponent = (*Runtime)(nil)
