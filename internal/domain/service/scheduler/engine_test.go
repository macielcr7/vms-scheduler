package scheduler

import (
	"context"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
)

type engineStub struct{}

func (engineStub) StartRecord(context.Context, requestcontext.RequestContext, StartRecordInput) (bool, string, uint64, error) {
	return true, "started", 99, nil
}

func (engineStub) DownloadReplay(context.Context, requestcontext.RequestContext, DownloadReplayInput) (bool, string, uint64, error) {
	return true, "started", 88, nil
}

func TestEngine_InterfaceContract(t *testing.T) {
	var engine Engine = engineStub{}

	accepted, message, recordingID, err := engine.StartRecord(context.Background(), requestcontext.RequestContext{}, StartRecordInput{
		Dvr: runtimeentity.Dvr{ID: 1},
	})
	if err != nil {
		t.Fatalf("StartRecord error: %v", err)
	}
	if !accepted || message != "started" || recordingID != 99 {
		t.Fatalf("accepted=%v message=%q recordingID=%d", accepted, message, recordingID)
	}

	replayAccepted, replayMessage, replaySessionID, err := engine.DownloadReplay(context.Background(), requestcontext.RequestContext{}, DownloadReplayInput{
		Dvr:   runtimeentity.Dvr{ID: 1},
		Start: time.Now().UTC().Add(-time.Minute),
		End:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("DownloadReplay error: %v", err)
	}
	if !replayAccepted || replayMessage != "started" || replaySessionID != 88 {
		t.Fatalf("accepted=%v message=%q replaySessionID=%d", replayAccepted, replayMessage, replaySessionID)
	}
}
