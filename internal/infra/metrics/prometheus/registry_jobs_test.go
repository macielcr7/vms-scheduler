package prometheus

import (
	"testing"
	"time"
)

func TestRegisteredJobsFollowGlobalLeadershipAndDeadlines(t *testing.T) {
	r, err := New()
	if err != nil {
		t.Fatal(err)
	}
	firstDue := time.Unix(1000, 0)
	r.RegisterJob("reconcile-conversion", firstDue)
	r.RegisterJob("retention-cleanup", firstDue)
	families, _ := r.registry.Gather()
	leaders := findMetricFamily(t, families, "vms_scheduler_job_leader")
	if !hasGaugeMetric(leaders, map[string]string{"job": "reconcile-conversion"}, 0) || !hasGaugeMetric(leaders, map[string]string{"job": "retention-cleanup"}, 0) {
		t.Fatal("jobs must initially be observable as standby")
	}
	r.SetJobLeader("all-jobs", true)
	r.RegisterJob("new-job", firstDue)
	r.SetJobNextDue("reconcile-conversion", time.Unix(2000, 0))
	r.RecordJobItems("reconcile-conversion", 7)
	r.RecordJob("reconcile-conversion", "completed", time.Second)
	r.SetQueueAge("conversion", time.Minute)
	families, _ = r.registry.Gather()
	leaders = findMetricFamily(t, families, "vms_scheduler_job_leader")
	for _, job := range []string{"reconcile-conversion", "retention-cleanup", "new-job"} {
		if !hasGaugeMetric(leaders, map[string]string{"job": job}, 1) {
			t.Fatalf("global leader not propagated to %s", job)
		}
	}
	if !hasGaugeMetric(findMetricFamily(t, families, "vms_scheduler_job_next_due_timestamp_seconds"), map[string]string{"job": "reconcile-conversion"}, 2000) {
		t.Fatal("missing deadline")
	}
	if !hasCounterMetric(findMetricFamily(t, families, "vms_scheduler_job_items_examined_total"), map[string]string{"job": "reconcile-conversion"}, 7) {
		t.Fatal("missing examined count")
	}
	if !hasGaugeMetric(findMetricFamily(t, families, "vms_scheduler_queue_oldest_age_seconds"), map[string]string{"queue": "conversion"}, 60) {
		t.Fatal("missing queue age")
	}
	now := float64(time.Now().Unix())
	obs := findMetricFamily(t, families, "vms_scheduler_queue_observed_timestamp_seconds")
	if !hasGaugeMetric(obs, map[string]string{"queue": "conversion"}, now) && !hasGaugeMetric(obs, map[string]string{"queue": "conversion"}, now-1) {
		t.Fatal("missing observation timestamp")
	}
	success := findMetricFamily(t, families, "vms_scheduler_job_last_success_timestamp_seconds")
	if !hasGaugeMetric(success, map[string]string{"job": "reconcile-conversion"}, now) && !hasGaugeMetric(success, map[string]string{"job": "reconcile-conversion"}, now-1) {
		t.Fatal("missing success timestamp")
	}
	r.RegisterJob("reconcile-conversion", firstDue) // Do not reset a running job on duplicate registration.
	r.SetJobLeader("all-jobs", false)
	families, _ = r.registry.Gather()
	leaders = findMetricFamily(t, families, "vms_scheduler_job_leader")
	for _, job := range []string{"reconcile-conversion", "retention-cleanup", "new-job"} {
		if !hasGaugeMetric(leaders, map[string]string{"job": job}, 0) {
			t.Fatalf("loss not propagated to %s", job)
		}
	}
	if !hasGaugeMetric(findMetricFamily(t, families, "vms_scheduler_job_next_due_timestamp_seconds"), map[string]string{"job": "reconcile-conversion"}, 2000) {
		t.Fatal("duplicate registration reset deadline")
	}
}
func TestIndividualJobLeadershipIsIndependent(t *testing.T) {
	r, _ := New()
	r.RegisterJob("first", time.Time{})
	r.RegisterJob("second", time.Time{})
	r.SetJobLeader("first", true)
	families, _ := r.registry.Gather()
	leaders := findMetricFamily(t, families, "vms_scheduler_job_leader")
	if !hasGaugeMetric(leaders, map[string]string{"job": "first"}, 1) || !hasGaugeMetric(leaders, map[string]string{"job": "second"}, 0) {
		t.Fatal("individual job leases must be independent")
	}
}
