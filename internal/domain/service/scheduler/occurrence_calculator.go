package scheduler

import (
	"fmt"
	"time"

	recordingschedule "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording_schedule"
)

type Occurrence struct {
	ScheduledStart time.Time
	ScheduledEnd   time.Time
	EffectiveStart time.Time
	EffectiveEnd   time.Time
	Duration       time.Duration
	NextRun        time.Time
	Due            bool
	InitializeOnly bool
	Policy         OccurrencePolicy
}

type OccurrencePolicy string

const (
	OccurrencePolicyFuture         OccurrencePolicy = "future"
	OccurrencePolicyOnTime         OccurrencePolicy = "on_time"
	OccurrencePolicyPartialCatchUp OccurrencePolicy = "partial_catch_up"
	OccurrencePolicyMissed         OccurrencePolicy = "missed"
)

func CalculateOccurrence(schedule recordingschedule.Schedule, now time.Time) (Occurrence, error) {
	schedule = schedule.Normalize()
	now = now.UTC()

	startTOD, err := parseClock(schedule.StartTime)
	if err != nil {
		return Occurrence{}, err
	}
	endTOD, err := parseClock(schedule.EndTime)
	if err != nil {
		return Occurrence{}, err
	}

	if !schedule.NextRunTime.IsZero() {
		start := schedule.NextRunTime.UTC()
		end := applyEnd(start, startTOD, endTOD)
		next, err := nextOccurrenceAfter(schedule, start.Add(time.Second))
		if err != nil {
			return Occurrence{}, err
		}
		return buildOccurrence(start, end, next, now), nil
	}

	next, err := nextOccurrenceAfter(schedule, now)
	if err != nil {
		return Occurrence{}, err
	}
	end := applyEnd(next, startTOD, endTOD)
	occurrence := buildOccurrence(next, end, next, now)
	occurrence.InitializeOnly = next.After(now)
	if occurrence.InitializeOnly {
		occurrence.Policy = OccurrencePolicyFuture
	}
	return occurrence, nil
}

func buildOccurrence(scheduledStart, scheduledEnd, nextRun, now time.Time) Occurrence {
	occurrence := Occurrence{
		ScheduledStart: scheduledStart,
		ScheduledEnd:   scheduledEnd,
		EffectiveStart: scheduledStart,
		EffectiveEnd:   scheduledEnd,
		Duration:       scheduledEnd.Sub(scheduledStart),
		NextRun:        nextRun,
		Policy:         OccurrencePolicyOnTime,
	}

	if scheduledStart.After(now) {
		occurrence.Policy = OccurrencePolicyFuture
		return occurrence
	}

	occurrence.Due = true
	if !now.Before(scheduledEnd) {
		occurrence.Policy = OccurrencePolicyMissed
		occurrence.EffectiveStart = time.Time{}
		occurrence.EffectiveEnd = time.Time{}
		occurrence.Duration = 0
		return occurrence
	}

	if now.After(scheduledStart) {
		occurrence.Policy = OccurrencePolicyPartialCatchUp
		occurrence.EffectiveStart = now
		occurrence.EffectiveEnd = scheduledEnd
		occurrence.Duration = scheduledEnd.Sub(now)
	}

	return occurrence
}

func nextOccurrenceAfter(schedule recordingschedule.Schedule, ref time.Time) (time.Time, error) {
	startTOD, err := parseClock(schedule.StartTime)
	if err != nil {
		return time.Time{}, err
	}
	allowed := normalizeDays(schedule.DaysOfWeek)
	ref = ref.UTC()
	for offset := 0; offset <= 8; offset++ {
		day := ref.AddDate(0, 0, offset)
		if _, ok := allowed[isoWeekday(day.Weekday())]; !ok {
			continue
		}
		candidate := dateAt(day, startTOD)
		if !candidate.Before(ref) {
			return candidate, nil
		}
	}
	return time.Time{}, fmt.Errorf("next occurrence not found")
}

func normalizeDays(days []uint32) map[uint32]struct{} {
	if len(days) == 0 {
		return map[uint32]struct{}{1: {}, 2: {}, 3: {}, 4: {}, 5: {}, 6: {}, 7: {}}
	}
	out := make(map[uint32]struct{}, len(days))
	for _, day := range days {
		if day >= 1 && day <= 7 {
			out[day] = struct{}{}
		}
	}
	if len(out) == 0 {
		return map[uint32]struct{}{1: {}, 2: {}, 3: {}, 4: {}, 5: {}, 6: {}, 7: {}}
	}
	return out
}

func parseClock(value string) (time.Duration, error) {
	t, err := time.Parse("15:04:05", value)
	if err != nil {
		return 0, fmt.Errorf("parse clock %q: %w", value, err)
	}
	return time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute + time.Duration(t.Second())*time.Second, nil
}

func dateAt(day time.Time, clock time.Duration) time.Time {
	base := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
	return base.Add(clock)
}

func applyEnd(start time.Time, startTOD, endTOD time.Duration) time.Time {
	day := time.Date(start.Year(), start.Month(), start.Day(), 0, 0, 0, 0, time.UTC)
	end := day.Add(endTOD)
	if endTOD <= startTOD {
		end = end.Add(24 * time.Hour)
	}
	return end
}

func isoWeekday(day time.Weekday) uint32 {
	if day == time.Sunday {
		return 7
	}
	return uint32(day)
}

// NextUnexpiredOccurrence returns the first occurrence after completedStart
// whose window has not elapsed, including an overnight window still in progress.
func NextUnexpiredOccurrence(schedule recordingschedule.Schedule, completedStart, now time.Time) (time.Time, error) {
	schedule = schedule.Normalize()
	startTOD, err := parseClock(schedule.StartTime)
	if err != nil {
		return time.Time{}, err
	}
	endTOD, err := parseClock(schedule.EndTime)
	if err != nil {
		return time.Time{}, err
	}

	reference := completedStart.UTC().Add(time.Second)
	if oldestPossible := now.UTC().Add(-24 * time.Hour); oldestPossible.After(reference) {
		reference = oldestPossible
	}
	next, err := nextOccurrenceAfter(schedule, reference)
	if err != nil {
		return time.Time{}, err
	}
	if !now.Before(applyEnd(next, startTOD, endTOD)) {
		return nextOccurrenceAfter(schedule, next.Add(time.Second))
	}
	return next, nil
}
