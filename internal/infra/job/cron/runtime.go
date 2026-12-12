package cron

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	"github.com/robfig/cron/v3"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
)

type OverlapPolicy string

const (
	OverlapPolicyAllow OverlapPolicy = "allow"
	OverlapPolicySkip  OverlapPolicy = "skip"
)

type Job struct {
	Name          string
	Schedule      string
	OverlapPolicy OverlapPolicy
	Run           func(context.Context) error
}

type Observer interface {
	RecordJob(job, status string, duration time.Duration)
	SetJobNextDue(job string, due time.Time)
}

var scheduleParser = cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

// FirstCompletionDeadline returns the first scheduled tick plus its execution budget.
func FirstCompletionDeadline(spec string, now time.Time, timeout time.Duration) (time.Time, error) {
	schedule, err := scheduleParser.Parse(spec)
	if err != nil {
		return time.Time{}, err
	}
	return completionDeadline(schedule, now, timeout), nil
}

func completionDeadline(schedule cron.Schedule, now time.Time, timeout time.Duration) time.Time {
	next := schedule.Next(now)
	if next.IsZero() {
		return time.Time{}
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return next.Add(timeout)
}

type Runtime struct {
	logger     *slog.Logger
	jobTimeout time.Duration
	observer   Observer
	jobs       []Job
}

func NewRuntime(logger *slog.Logger, jobTimeout time.Duration, observer Observer, jobs ...Job) *Runtime {
	if logger == nil {
		logger = slog.Default()
	}
	if jobTimeout <= 0 {
		jobTimeout = 30 * time.Second
	}

	return &Runtime{
		logger:     logger,
		jobTimeout: jobTimeout,
		observer:   observer,
		jobs:       jobs,
	}
}

func (r *Runtime) Name() string {
	return "cron"
}

func (r *Runtime) Run(ctx context.Context) error {
	runner := cron.New(cron.WithSeconds())
	for _, job := range r.jobs {
		job := job
		if job.Name == "" {
			return fmt.Errorf("job name is required")
		}
		if job.Schedule == "" {
			return fmt.Errorf("job schedule is required: %s", job.Name)
		}
		if job.Run == nil {
			return fmt.Errorf("job run is required: %s", job.Name)
		}
		policy, err := normalizeOverlapPolicy(job.OverlapPolicy)
		if err != nil {
			return fmt.Errorf("job overlap policy is invalid: %s", job.Name)
		}
		guard := &jobOverlapGuard{}
		schedule, err := scheduleParser.Parse(job.Schedule)
		if err != nil {
			return fmt.Errorf("add cron job %s: %w", job.Name, err)
		}
		if r.observer != nil {
			r.observer.SetJobNextDue(job.Name, completionDeadline(schedule, time.Now(), r.jobTimeout))
		}

		runner.Schedule(schedule, cron.FuncJob(func() {
			if ctx.Err() != nil {
				return
			}
			if !guard.Start(policy) {
				if r.observer != nil {
					r.observer.RecordJob(job.Name, "skipped_overlap", 0)
				}
				r.logger.Warn("scheduler job skipped due to overlap", "job", job.Name, "schedule", job.Schedule)
				return
			}
			defer guard.Done(policy)

			jobCtx, cancel := context.WithTimeout(ctx, r.jobTimeout)
			defer cancel()
			if jobCtx.Err() != nil {
				return
			}
			correlationID := appshared.NewCorrelationID()
			jobCtx = appshared.WithCorrelationID(jobCtx, correlationID)
			jobCtx, span := otel.Tracer("vms-scheduler/cron").Start(jobCtx, "scheduler_job")
			span.SetAttributes(
				attribute.String("correlation_id", correlationID),
				attribute.String("scheduler.job", job.Name),
				attribute.String("scheduler.schedule", job.Schedule),
			)
			defer span.End()

			startedAt := time.Now().UTC()
			r.logger.Info("scheduler job started", "job", job.Name, "schedule", job.Schedule, "correlation_id", correlationID)
			if err := errors.Join(job.Run(jobCtx), jobCtx.Err()); err != nil {
				span.RecordError(err)
				span.SetStatus(otelcodes.Error, err.Error())
				if r.observer != nil {
					r.observer.RecordJob(job.Name, jobFailureStatus(err), time.Since(startedAt))
				}
				r.logger.Error("scheduler job failed", "job", job.Name, "correlation_id", correlationID, "err", err, "duration", time.Since(startedAt).String())
				return
			}
			if r.observer != nil {
				r.observer.RecordJob(job.Name, "completed", time.Since(startedAt))
				r.observer.SetJobNextDue(job.Name, completionDeadline(schedule, time.Now(), r.jobTimeout))
			}
			r.logger.Info("scheduler job completed", "job", job.Name, "correlation_id", correlationID, "duration", time.Since(startedAt).String())
		}))
	}

	runner.Start()
	<-ctx.Done()

	// Returning before the running jobs exit would let the coordinator
	// release the lease while a job can still perform effects.
	<-runner.Stop().Done()
	return nil
}

var _ appshared.RuntimeComponent = (*Runtime)(nil)

type jobOverlapGuard struct {
	mu      sync.Mutex
	running bool
}

func (g *jobOverlapGuard) Start(policy OverlapPolicy) bool {
	if policy != OverlapPolicySkip {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.running {
		return false
	}
	g.running = true
	return true
}

func (g *jobOverlapGuard) Done(policy OverlapPolicy) {
	if policy != OverlapPolicySkip {
		return
	}
	g.mu.Lock()
	g.running = false
	g.mu.Unlock()
}

func normalizeOverlapPolicy(policy OverlapPolicy) (OverlapPolicy, error) {
	switch policy {
	case OverlapPolicyAllow:
		return OverlapPolicyAllow, nil
	case "", OverlapPolicySkip:
		return OverlapPolicySkip, nil
	default:
		return "", fmt.Errorf("unsupported overlap policy: %s", policy)
	}
}

func jobFailureStatus(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "failed"
}
