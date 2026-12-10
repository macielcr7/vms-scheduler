package prometheus

import (
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

func TestRegistryRecordsMetrics(t *testing.T) {
	registry, err := New()
	if err != nil {
		t.Fatalf("New() err=%v", err)
	}

	registry.RecordJob("due-schedules", "completed", 2*time.Second)
	registry.SetConnected(true)
	registry.SetJobLeader("due-schedules", true)
	registry.RecordLeadershipTransition("due-schedules", "started")

	families, err := registry.registry.Gather()
	if err != nil {
		t.Fatalf("Gather() err=%v", err)
	}

	jobsTotal := findMetricFamily(t, families, "vms_scheduler_jobs_total")
	if !hasCounterMetric(jobsTotal, map[string]string{"job": "due-schedules", "status": "completed"}, 1) {
		t.Fatalf("expected jobs_total metric")
	}

	connected := findMetricFamily(t, families, "vms_scheduler_rabbitmq_connected")
	if !hasGaugeValue(connected, 1) {
		t.Fatalf("expected rabbitmq_connected gauge=1")
	}

	leader := findMetricFamily(t, families, "vms_scheduler_leader")
	if !hasGaugeValue(leader, 1) {
		t.Fatalf("expected aggregate leader gauge=1")
	}

	jobLeader := findMetricFamily(t, families, "vms_scheduler_job_leader")
	if !hasGaugeMetric(jobLeader, map[string]string{"job": "due-schedules"}, 1) {
		t.Fatalf("expected per-job leader gauge")
	}

	leadership := findMetricFamily(t, families, "vms_scheduler_leadership_transitions_total")
	if !hasCounterMetric(leadership, map[string]string{"job": "due-schedules", "state": "started"}, 1) {
		t.Fatalf("expected leadership transition metric")
	}
}

func findMetricFamily(t *testing.T, families []*dto.MetricFamily, name string) *dto.MetricFamily {
	t.Helper()
	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	t.Fatalf("metric family %q not found", name)
	return nil
}

func hasCounterMetric(family *dto.MetricFamily, labels map[string]string, value float64) bool {
	for _, metric := range family.GetMetric() {
		if metric.GetCounter() == nil || metric.GetCounter().GetValue() != value {
			continue
		}
		if hasLabels(metric, labels) {
			return true
		}
	}
	return false
}

func hasGaugeValue(family *dto.MetricFamily, value float64) bool {
	for _, metric := range family.GetMetric() {
		if metric.GetGauge() != nil && metric.GetGauge().GetValue() == value {
			return true
		}
	}
	return false
}

func hasGaugeMetric(family *dto.MetricFamily, labels map[string]string, value float64) bool {
	for _, metric := range family.GetMetric() {
		if metric.GetGauge() == nil || metric.GetGauge().GetValue() != value {
			continue
		}
		if hasLabels(metric, labels) {
			return true
		}
	}
	return false
}

func hasLabels(metric *dto.Metric, labels map[string]string) bool {
	if len(metric.GetLabel()) != len(labels) {
		return false
	}
	for _, pair := range metric.GetLabel() {
		if labels[pair.GetName()] != pair.GetValue() {
			return false
		}
	}
	return true
}
