package recording_schedule

import "testing"

func TestScheduleNormalize(t *testing.T) {
	t.Parallel()

	got := (Schedule{
		ScheduleName: "  Horario comercial  ",
		StartTime:    " 08:00:00 ",
		EndTime:      " 18:00:00 ",
		Status:       " ACTIVE ",
	}).Normalize()

	if got.ScheduleName != "Horario comercial" || got.StartTime != "08:00:00" || got.EndTime != "18:00:00" {
		t.Fatalf("schedule=%+v", got)
	}
	if got.Status != "active" {
		t.Fatalf("schedule=%+v", got)
	}
}
