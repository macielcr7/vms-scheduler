package scheduler

import (
	"context"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
)

type StartRecordInput struct {
	Dvr             runtimeentity.Dvr
	CameraID        uint64
	Channel         uint32
	StreamType      string
	DurationSeconds uint32
	ScheduledEnd    time.Time
	FilePath        string
	RecordingID     uint64
}

type DownloadReplayInput struct {
	Dvr             runtimeentity.Dvr
	CameraID        uint64
	Channel         uint32
	StreamType      string
	Start           time.Time
	End             time.Time
	FilePath        string
	ReplaySessionID uint64
}

type Engine interface {
	StartRecord(ctx context.Context, rctx requestcontext.RequestContext, in StartRecordInput) (accepted bool, message string, recordingID uint64, err error)
	DownloadReplay(ctx context.Context, rctx requestcontext.RequestContext, in DownloadReplayInput) (accepted bool, message string, replaySessionID uint64, err error)
}
