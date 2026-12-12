package period_recording_enqueue

import (
	"context"
	"errors"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	conversion "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	period "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	repo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	svc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
	"testing"
	"time"
)

type mediaFake struct{ repo.MediaRepository }

func (mediaFake) ListPendingPeriodRecordings(context.Context, requestcontext.RequestContext, uint32) ([]period.PeriodRecording, error) {
	return []period.PeriodRecording{{ID: 11, Status: "pending", ReleaseAt: time.Now().Add(time.Hour)}}, nil
}

type runsFake struct{ scheduled bool }

func (*runsFake) ListDuePeriodRuns(context.Context, requestcontext.RequestContext, uint32) (repo.DuePeriodRuns, error) {
	panic("unexpected")
}
func (f *runsFake) SchedulePeriodRun(_ context.Context, _ requestcontext.RequestContext, id uint64) (bool, error) {
	if id != 11 {
		panic("wrong id")
	}
	f.scheduled = true
	return true, nil
}
func (*runsFake) ClaimPeriodRun(context.Context, requestcontext.RequestContext, uint64, string, uint32) (repo.PeriodRun, error) {
	panic("unexpected")
}
func (*runsFake) FinishPeriodRun(context.Context, requestcontext.RequestContext, uint64, string, uint64, bool, bool, string) (bool, error) {
	panic("unexpected")
}

type publisherFake struct {
	runs   *runsFake
	err    error
	called bool
}

func (*publisherFake) PublishConversion(context.Context, conversion.Candidate) error {
	panic("unexpected")
}
func (p *publisherFake) PublishDelayedPeriodRecording(_ context.Context, job svc.PeriodRecordingJob) error {
	if !p.runs.scheduled {
		panic("notification published before scheduled state")
	}
	if job.PeriodRecordingID != 11 {
		panic("wrong id")
	}
	p.called = true
	return p.err
}
func TestSchedulePersistsBeforePublishingAndSurvivesFailure(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "published", true: "lost"}[fail], func(t *testing.T) {
			runs := &runsFake{}
			pub := &publisherFake{runs: runs}
			if fail {
				pub.err = errors.New("broker down")
			}
			out, err := (RunPendingPeriodRecordings{Media: mediaFake{}, Runs: runs, Publisher: pub}).Execute(context.Background(), RunInput{})
			if !runs.scheduled || !pub.called || (err != nil) != fail {
				t.Fatalf("scheduled=%v called=%v out=%+v err=%v", runs.scheduled, pub.called, out, err)
			}
			if fail && out.Failed != 1 {
				t.Fatalf("out=%+v", out)
			}
		})
	}
}
