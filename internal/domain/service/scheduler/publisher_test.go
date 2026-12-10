package scheduler

import (
	"context"
	"testing"
	"time"

	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
)

type publisherStub struct {
	candidate conversioncandidate.Candidate
	job       PeriodRecordingJob
}

func (p *publisherStub) PublishConversion(_ context.Context, candidate conversioncandidate.Candidate) error {
	p.candidate = candidate
	return nil
}

func (p *publisherStub) PublishDelayedPeriodRecording(_ context.Context, job PeriodRecordingJob) error {
	p.job = job
	return nil
}

func TestPublisherInterfaceContract(t *testing.T) {
	t.Parallel()

	var publisher Publisher = &publisherStub{}
	candidate := conversioncandidate.Candidate{MediaType: conversioncandidate.MediaTypeRecording, MediaID: 15}
	if err := publisher.PublishConversion(context.Background(), candidate); err != nil {
		t.Fatalf("PublishConversion error: %v", err)
	}
	job := PeriodRecordingJob{PeriodRecordingID: 22, ReleaseAt: time.Now().UTC()}
	if err := publisher.PublishDelayedPeriodRecording(context.Background(), job); err != nil {
		t.Fatalf("PublishDelayedPeriodRecording error: %v", err)
	}
}
