package prometheus

import (
	"fmt"
	"net/http"
	"sync"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Registry struct {
	registry           *prom.Registry
	jobsTotal          *prom.CounterVec
	jobDurationSeconds *prom.HistogramVec
	rabbitConnected    prom.Gauge
	leaderGauge        prom.Gauge
	jobLeaderGauge     *prom.GaugeVec
	leadershipTotal    *prom.CounterVec
	jobLastSuccess     *prom.GaugeVec
	jobNextDue         *prom.GaugeVec
	jobItemsExamined   *prom.CounterVec
	queueOldestAge     *prom.GaugeVec
	queueObservedAt    *prom.GaugeVec
	registeredJobs     map[string]struct{}
	mu                 sync.Mutex
	jobLeadership      map[string]bool
}

func New() (*Registry, error) {
	registry := prom.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	jobsTotal := prom.NewCounterVec(
		prom.CounterOpts{
			Name: "vms_scheduler_jobs_total",
			Help: "Total de execuções dos jobs do scheduler por status final.",
		},
		[]string{"job", "status"},
	)
	jobDurationSeconds := prom.NewHistogramVec(
		prom.HistogramOpts{
			Name:    "vms_scheduler_job_duration_seconds",
			Help:    "Duração das execuções de jobs do scheduler por status final.",
			Buckets: prom.DefBuckets,
		},
		[]string{"job", "status"},
	)
	rabbitConnected := prom.NewGauge(
		prom.GaugeOpts{
			Name: "vms_scheduler_rabbitmq_connected",
			Help: "Estado atual da conexão do publisher com RabbitMQ (1 conectado, 0 desconectado).",
		},
	)
	leaderGauge := prom.NewGauge(
		prom.GaugeOpts{
			Name: "vms_scheduler_leader",
			Help: "Indica se esta réplica do scheduler é a líder atual de jobs (1 líder, 0 standby).",
		},
	)
	jobLeaderGauge := prom.NewGaugeVec(
		prom.GaugeOpts{
			Name: "vms_scheduler_job_leader",
			Help: "Indica se esta réplica do scheduler lidera o lease de um job específico (1 líder, 0 standby).",
		},
		[]string{"job"},
	)
	leadershipTotal := prom.NewCounterVec(
		prom.CounterOpts{
			Name: "vms_scheduler_leadership_transitions_total",
			Help: "Total de transições de liderança do scheduler por estado.",
		},
		[]string{"job", "state"},
	)

	jobLastSuccess := prom.NewGaugeVec(prom.GaugeOpts{Name: "vms_scheduler_job_last_success_timestamp_seconds", Help: "Unix time of the last successful execution on this replica (0 means none)."}, []string{"job"})
	jobNextDue := prom.NewGaugeVec(prom.GaugeOpts{Name: "vms_scheduler_job_next_due_timestamp_seconds", Help: "Unix deadline for the next successful job execution on this replica."}, []string{"job"})
	jobItemsExamined := prom.NewCounterVec(prom.CounterOpts{Name: "vms_scheduler_job_items_examined_total", Help: "Items examined by scheduler jobs on this replica."}, []string{"job"})
	queueOldestAge := prom.NewGaugeVec(prom.GaugeOpts{Name: "vms_scheduler_queue_oldest_age_seconds", Help: "Age of the oldest pending item at the last successful queue observation; 0 means empty."}, []string{"queue"})
	queueObservedAt := prom.NewGaugeVec(prom.GaugeOpts{Name: "vms_scheduler_queue_observed_timestamp_seconds", Help: "Unix time of the last successful queue age observation."}, []string{"queue"})
	for _, collector := range []prom.Collector{jobLastSuccess, jobNextDue, jobItemsExamined, queueOldestAge, queueObservedAt} {
		if err := registry.Register(collector); err != nil {
			return nil, fmt.Errorf("register scheduler observer: %w", err)
		}
	}

	if err := registry.Register(jobsTotal); err != nil {
		return nil, fmt.Errorf("register jobsTotal: %w", err)
	}
	if err := registry.Register(jobDurationSeconds); err != nil {
		return nil, fmt.Errorf("register jobDurationSeconds: %w", err)
	}
	if err := registry.Register(rabbitConnected); err != nil {
		return nil, fmt.Errorf("register rabbitConnected: %w", err)
	}
	if err := registry.Register(leaderGauge); err != nil {
		return nil, fmt.Errorf("register leaderGauge: %w", err)
	}
	if err := registry.Register(jobLeaderGauge); err != nil {
		return nil, fmt.Errorf("register jobLeaderGauge: %w", err)
	}
	if err := registry.Register(leadershipTotal); err != nil {
		return nil, fmt.Errorf("register leadershipTotal: %w", err)
	}

	return &Registry{
		registry:           registry,
		jobsTotal:          jobsTotal,
		jobDurationSeconds: jobDurationSeconds,
		rabbitConnected:    rabbitConnected,
		leaderGauge:        leaderGauge,
		jobLeaderGauge:     jobLeaderGauge,
		leadershipTotal:    leadershipTotal,
		jobLastSuccess:     jobLastSuccess,
		jobNextDue:         jobNextDue,
		jobItemsExamined:   jobItemsExamined,
		queueOldestAge:     queueOldestAge,
		queueObservedAt:    queueObservedAt,
		registeredJobs:     make(map[string]struct{}),
		jobLeadership:      make(map[string]bool),
	}, nil
}

func (r *Registry) Handler() http.Handler {
	return promhttp.HandlerFor(r.registry, promhttp.HandlerOpts{})
}

func (r *Registry) RecordJob(job, status string, duration time.Duration) {
	r.jobsTotal.WithLabelValues(job, status).Inc()
	r.jobDurationSeconds.WithLabelValues(job, status).Observe(duration.Seconds())
	if status == "completed" {
		r.jobLastSuccess.WithLabelValues(job).Set(float64(time.Now().Unix()))
	}
}

func (r *Registry) SetConnected(connected bool) {
	if connected {
		r.rabbitConnected.Set(1)
		return
	}
	r.rabbitConnected.Set(0)
}

// RegisterJob exposes each configured job even before a replica acquires its lease.
func (r *Registry) RegisterJob(job string, firstDue time.Time) {
	if job == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.registeredJobs[job]; ok {
		return
	}
	r.registeredJobs[job] = struct{}{}
	leader, exists := r.jobLeadership[job]
	if !exists {
		leader = r.jobLeadership["all-jobs"]
		r.jobLeadership[job] = leader
	}
	if leader {
		r.jobLeaderGauge.WithLabelValues(job).Set(1)
	} else {
		r.jobLeaderGauge.WithLabelValues(job).Set(0)
	}
	r.jobLastSuccess.WithLabelValues(job).Set(0)
	r.jobItemsExamined.WithLabelValues(job).Add(0)
	r.setJobNextDue(job, firstDue)
}

// SetJobNextDue sets the deadline for the next successful execution.
func (r *Registry) SetJobNextDue(job string, due time.Time) { r.setJobNextDue(job, due) }
func (r *Registry) setJobNextDue(job string, due time.Time) {
	value := float64(0)
	if !due.IsZero() {
		value = float64(due.Unix())
	}
	r.jobNextDue.WithLabelValues(job).Set(value)
}

// RecordJobItems counts items examined by a job.
func (r *Registry) RecordJobItems(job string, count int) {
	if count < 0 {
		return
	}
	r.jobItemsExamined.WithLabelValues(job).Add(float64(count))
}

// SetQueueAge records the oldest pending item's age and observation time.
// A zero age means the queue was empty (or its oldest item was younger than a second).
func (r *Registry) SetQueueAge(queue string, age time.Duration) {
	if age < 0 {
		age = 0
	}
	r.queueOldestAge.WithLabelValues(queue).Set(age.Seconds())
	r.queueObservedAt.WithLabelValues(queue).Set(float64(time.Now().Unix()))
}

func (r *Registry) SetJobLeader(job string, leader bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.jobLeadership[job] = leader
	value := float64(0)
	if leader {
		value = 1
	}
	if job == "all-jobs" {
		for name := range r.registeredJobs {
			r.jobLeadership[name] = leader
			r.jobLeaderGauge.WithLabelValues(name).Set(value)
		}
	} else {
		r.jobLeaderGauge.WithLabelValues(job).Set(value)
	}
	active := false
	for _, value := range r.jobLeadership {
		if value {
			active = true
			break
		}
	}
	if active {
		r.leaderGauge.Set(1)
	} else {
		r.leaderGauge.Set(0)
	}
}

func (r *Registry) RecordLeadershipTransition(job, state string) {
	r.leadershipTotal.WithLabelValues(job, state).Inc()
}
