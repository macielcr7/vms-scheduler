package scheduler

import (
	"testing"
	"time"

	recordingschedule "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording_schedule"
)

func TestCalculateOccurrence_UsesNextRunWhenPresent(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 3, 16, 10, 30, 0, 0, time.UTC)
	nextRun := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	occurrence, err := CalculateOccurrence(recordingschedule.Schedule{
		StartTime:   "10:00:00",
		EndTime:     "11:00:00",
		DaysOfWeek:  []uint32{1},
		NextRunTime: nextRun,
	}, now)
	if err != nil {
		t.Fatalf("CalculateOccurrence error: %v", err)
	}
	if !occurrence.Due || occurrence.ScheduledStart != nextRun || occurrence.ScheduledEnd.Sub(occurrence.ScheduledStart) != time.Hour {
		t.Fatalf("occurrence=%+v", occurrence)
	}
	if occurrence.EffectiveStart != now || occurrence.EffectiveEnd != occurrence.ScheduledEnd || occurrence.Policy != OccurrencePolicyPartialCatchUp || occurrence.Duration != 30*time.Minute {
		t.Fatalf("occurrence=%+v", occurrence)
	}
	if occurrence.NextRun.IsZero() || !occurrence.NextRun.After(nextRun) {
		t.Fatalf("occurrence=%+v", occurrence)
	}
}

func TestCalculateOccurrence_InitializesFutureRun(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 3, 16, 7, 0, 0, 0, time.UTC)
	occurrence, err := CalculateOccurrence(recordingschedule.Schedule{
		StartTime:  "08:00:00",
		EndTime:    "09:00:00",
		DaysOfWeek: []uint32{1},
	}, now)
	if err != nil {
		t.Fatalf("CalculateOccurrence error: %v", err)
	}
	if !occurrence.InitializeOnly || occurrence.Due || !occurrence.ScheduledStart.After(now) || occurrence.Policy != OccurrencePolicyFuture {
		t.Fatalf("occurrence=%+v", occurrence)
	}
}

func TestCalculateOccurrence_HandlesOvernightWindow(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 3, 16, 23, 30, 0, 0, time.UTC)
	nextRun := time.Date(2026, 3, 16, 23, 0, 0, 0, time.UTC)
	occurrence, err := CalculateOccurrence(recordingschedule.Schedule{
		StartTime:   "23:00:00",
		EndTime:     "01:00:00",
		DaysOfWeek:  []uint32{1},
		NextRunTime: nextRun,
	}, now)
	if err != nil {
		t.Fatalf("CalculateOccurrence error: %v", err)
	}
	if occurrence.ScheduledEnd.Sub(occurrence.ScheduledStart) != 2*time.Hour {
		t.Fatalf("occurrence=%+v", occurrence)
	}
	if occurrence.EffectiveStart != now || occurrence.EffectiveEnd != occurrence.ScheduledEnd || occurrence.Policy != OccurrencePolicyPartialCatchUp {
		t.Fatalf("occurrence=%+v", occurrence)
	}
}

func TestCalculateOccurrence_MarksMissedWindow(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 3, 16, 12, 0, 0, 0, time.UTC)
	nextRun := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	occurrence, err := CalculateOccurrence(recordingschedule.Schedule{
		StartTime:   "10:00:00",
		EndTime:     "11:00:00",
		DaysOfWeek:  []uint32{1},
		NextRunTime: nextRun,
	}, now)
	if err != nil {
		t.Fatalf("CalculateOccurrence error: %v", err)
	}
	if !occurrence.Due || occurrence.Policy != OccurrencePolicyMissed {
		t.Fatalf("occurrence=%+v", occurrence)
	}
	if !occurrence.EffectiveStart.IsZero() || !occurrence.EffectiveEnd.IsZero() || occurrence.Duration != 0 {
		t.Fatalf("occurrence=%+v", occurrence)
	}
}

func TestCalculateOccurrence_ClampsPartialWindowToRemainingDuration(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 3, 16, 10, 5, 0, 0, time.UTC)
	nextRun := time.Date(2026, 3, 16, 10, 0, 0, 0, time.UTC)
	occurrence, err := CalculateOccurrence(recordingschedule.Schedule{
		StartTime:   "10:00:00",
		EndTime:     "11:00:00",
		DaysOfWeek:  []uint32{1},
		NextRunTime: nextRun,
	}, now)
	if err != nil {
		t.Fatalf("CalculateOccurrence error: %v", err)
	}
	if occurrence.Policy != OccurrencePolicyPartialCatchUp || occurrence.EffectiveStart != now || occurrence.Duration != 55*time.Minute {
		t.Fatalf("occurrence=%+v", occurrence)
	}
}
