package coordination

import "testing"

func TestJobLeaseName(t *testing.T) {
	got := JobLeaseName("VMS_SCHEDULER_JOBS", "reconcile_conversion")
	want := "vms-scheduler-jobs-reconcile-conversion"
	if got != want {
		t.Fatalf("JobLeaseName() = %q, want %q", got, want)
	}
}
