package scheduler

import (
	"context"
	"time"

	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
)

type PeriodRecordingJob struct {
	PeriodRecordingID uint64
	ReleaseAt         time.Time
	CorrelationID     string
}

type Publisher interface {
	PublishConversion(ctx context.Context, candidate conversioncandidate.Candidate) error
	PublishDelayedPeriodRecording(ctx context.Context, job PeriodRecordingJob) error
}
