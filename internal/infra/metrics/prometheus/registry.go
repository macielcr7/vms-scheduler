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
		jobLeadership:      make(map[string]bool),
	}, nil
}

func (r *Registry) Handler() http.Handler {
	return promhttp.HandlerFor(r.registry, promhttp.HandlerOpts{})
}

func (r *Registry) RecordJob(job, status string, duration time.Duration) {
	r.jobsTotal.WithLabelValues(job, status).Inc()
	r.jobDurationSeconds.WithLabelValues(job, status).Observe(duration.Seconds())
}

func (r *Registry) SetConnected(connected bool) {
	if connected {
		r.rabbitConnected.Set(1)
		return
	}
	r.rabbitConnected.Set(0)
}

func (r *Registry) SetJobLeader(job string, leader bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.jobLeadership[job] = leader
	if leader {
		r.jobLeaderGauge.WithLabelValues(job).Set(1)
	} else {
		r.jobLeaderGauge.WithLabelValues(job).Set(0)
	}
	active := 0
	for _, value := range r.jobLeadership {
		if value {
			active++
		}
	}
	if active > 0 {
		r.leaderGauge.Set(1)
		return
	}
	r.leaderGauge.Set(0)
}

func (r *Registry) RecordLeadershipTransition(job, state string) {
	r.leadershipTotal.WithLabelValues(job, state).Inc()
}
