package recording_schedule

import (
	"strings"
	"time"
)

type Schedule struct {
	ID            uint64
	DvrID         uint64
	CameraID      uint64
	UserID        uint64
	ScheduleName  string
	RetentionDays uint32
	Enabled       bool
	StartTime     string
	EndTime       string
	DaysOfWeek    []uint32
	Status        string
	LastRunTime   time.Time
	NextRunTime   time.Time
}

func (s Schedule) Normalize() Schedule {
	s.ScheduleName = strings.TrimSpace(s.ScheduleName)
	s.StartTime = strings.TrimSpace(s.StartTime)
	s.EndTime = strings.TrimSpace(s.EndTime)
	s.Status = strings.ToLower(strings.TrimSpace(s.Status))
	return s
}
