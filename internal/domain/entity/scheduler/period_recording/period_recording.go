package periodrecording

import (
	"strings"
	"time"
)

type PeriodRecording struct {
	ID              uint64
	DvrID           uint64
	CameraID        uint64
	UserID          uint64
	StartTime       time.Time
	EndTime         time.Time
	ReleaseAt       time.Time
	Status          string
	StatusMessage   string
	ReplaySessionID uint64
}

func (p PeriodRecording) Normalize() PeriodRecording {
	p.StartTime = p.StartTime.UTC()
	p.EndTime = p.EndTime.UTC()
	p.ReleaseAt = p.ReleaseAt.UTC()
	p.Status = strings.ToLower(strings.TrimSpace(p.Status))
	p.StatusMessage = strings.TrimSpace(p.StatusMessage)
	return p
}
