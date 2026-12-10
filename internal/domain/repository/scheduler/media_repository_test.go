package scheduler

import (
	"context"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	periodrecordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/period_recording"
	recordingentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/recording"
	replaysessionentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/replay_session"
)

type mediaRepositoryStub struct{}

func (mediaRepositoryStub) CreateScheduledRecording(context.Context, requestcontext.RequestContext, CreateScheduledRecordingInput) (recordingentity.Recording, error) {
	return recordingentity.Recording{ID: 15, FilePath: "recordings/15.dav"}, nil
}

func (mediaRepositoryStub) UpdateRecordingStatus(context.Context, requestcontext.RequestContext, uint64, string) error {
	return nil
}

func (mediaRepositoryStub) CreateReplaySession(context.Context, requestcontext.RequestContext, uint64, uint64, uint64, time.Time, time.Time, string) (replaysessionentity.ReplaySession, error) {
	return replaysessionentity.ReplaySession{ID: 18, FilePath: "replays/18.dav"}, nil
}

func (mediaRepositoryStub) UpdateReplaySessionStatus(context.Context, requestcontext.RequestContext, uint64, string, string) error {
	return nil
}

func (mediaRepositoryStub) ListReleasedPeriodRecordings(context.Context, requestcontext.RequestContext, time.Time, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return []periodrecordingentity.PeriodRecording{{ID: 21, Status: "pending"}}, nil
}

func (mediaRepositoryStub) ListPendingPeriodRecordings(context.Context, requestcontext.RequestContext, uint32) ([]periodrecordingentity.PeriodRecording, error) {
	return []periodrecordingentity.PeriodRecording{{ID: 22, Status: "pending"}}, nil
}

func (mediaRepositoryStub) GetPeriodRecording(context.Context, requestcontext.RequestContext, uint64) (periodrecordingentity.PeriodRecording, error) {
	return periodrecordingentity.PeriodRecording{ID: 21, Status: "pending"}, nil
}

func (mediaRepositoryStub) UpdatePeriodRecordingStatus(context.Context, requestcontext.RequestContext, uint64, PeriodRecordingUpdateStatusPatch) (bool, error) {
	return true, nil
}

func (mediaRepositoryStub) ListPendingConversion(context.Context, requestcontext.RequestContext, []string, uint32) ([]conversioncandidate.Candidate, error) {
	return []conversioncandidate.Candidate{{MediaType: conversioncandidate.MediaTypeRecording, MediaID: 15}}, nil
}

func (mediaRepositoryStub) MarkConversionQueued(context.Context, requestcontext.RequestContext, conversioncandidate.Candidate) error {
	return nil
}

func (mediaRepositoryStub) ListExpired(context.Context, requestcontext.RequestContext, time.Time, uint32, uint32) ([]cleanupcandidate.Candidate, error) {
	return []cleanupcandidate.Candidate{{MediaType: "recording", MediaID: 15}}, nil
}

func (mediaRepositoryStub) DeleteMedia(context.Context, requestcontext.RequestContext, string, uint64) error {
	return nil
}

func TestMediaRepositoryInterfaceContract(t *testing.T) {
	t.Parallel()

	var repo MediaRepository = mediaRepositoryStub{}

	recordingValue, err := repo.CreateScheduledRecording(context.Background(), requestcontext.RequestContext{}, CreateScheduledRecordingInput{CameraID: 9})
	if err != nil {
		t.Fatalf("CreateScheduledRecording error: %v", err)
	}
	pending, err := repo.ListPendingConversion(context.Background(), requestcontext.RequestContext{}, []string{"pending", "queued"}, 10)
	if err != nil {
		t.Fatalf("ListPendingConversion error: %v", err)
	}
	expired, err := repo.ListExpired(context.Background(), requestcontext.RequestContext{}, time.Now().UTC(), 30, 10)
	if err != nil {
		t.Fatalf("ListExpired error: %v", err)
	}
	if recordingValue.ID != 15 || len(pending) != 1 || len(expired) != 1 {
		t.Fatalf("recording=%+v pending=%+v expired=%+v", recordingValue, pending, expired)
	}
}
