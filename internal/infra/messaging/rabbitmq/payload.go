package rabbitmq

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

type conversionJobPayload struct {
	JobID           string `json:"job_id"`
	MediaType       string `json:"media_type"`
	MediaID         uint64 `json:"media_id"`
	SourceFilePath  string `json:"source_file_path"`
	TargetFilePath  string `json:"target_file_path"`
	SourceFrameRate string `json:"source_frame_rate,omitempty"`
	RequestedAt     string `json:"requested_at"`
}

type periodRecordingJobPayload struct {
	JobID             string `json:"job_id"`
	PeriodRecordingID uint64 `json:"period_recording_id"`
	ReleaseAt         string `json:"release_at"`
	RequestedAt       string `json:"requested_at"`
	CorrelationID     string `json:"correlation_id,omitempty"`
}

func encodePayload(candidate conversioncandidate.Candidate, now time.Time) ([]byte, error) {
	if candidate.MediaType != conversioncandidate.MediaTypeRecording && candidate.MediaType != conversioncandidate.MediaTypeReplay {
		return nil, fmt.Errorf("invalid media type: %q", candidate.MediaType)
	}
	if candidate.MediaID == 0 {
		return nil, fmt.Errorf("media_id is required")
	}
	if candidate.SourceFilePath == "" {
		return nil, fmt.Errorf("source_file_path is required")
	}
	if candidate.TargetFilePath == "" {
		return nil, fmt.Errorf("target_file_path is required")
	}
	target, err := candidate.JobTargetFilePath()
	if err != nil {
		return nil, err
	}

	payload := conversionJobPayload{
		JobID:           uuid.NewString(),
		MediaType:       candidate.MediaType,
		MediaID:         candidate.MediaID,
		SourceFilePath:  candidate.SourceFilePath,
		TargetFilePath:  target,
		SourceFrameRate: candidate.SourceFrameRate,
		RequestedAt:     now.UTC().Format(time.RFC3339),
	}
	return json.Marshal(payload)
}

func encodePeriodRecordingPayload(job schedulersvc.PeriodRecordingJob, now time.Time) ([]byte, error) {
	if job.PeriodRecordingID == 0 {
		return nil, fmt.Errorf("period_recording_id is required")
	}
	if job.ReleaseAt.IsZero() {
		return nil, fmt.Errorf("release_at is required")
	}

	payload := periodRecordingJobPayload{
		JobID:             uuid.NewString(),
		PeriodRecordingID: job.PeriodRecordingID,
		ReleaseAt:         job.ReleaseAt.UTC().Format(time.RFC3339),
		RequestedAt:       now.UTC().Format(time.RFC3339),
		CorrelationID:     job.CorrelationID,
	}
	return json.Marshal(payload)
}

func decodePeriodRecordingPayload(body []byte) (periodRecordingJobPayload, error) {
	var payload periodRecordingJobPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return periodRecordingJobPayload{}, err
	}
	if payload.PeriodRecordingID == 0 {
		return periodRecordingJobPayload{}, fmt.Errorf("period_recording_id is required")
	}
	if payload.ReleaseAt == "" {
		return periodRecordingJobPayload{}, fmt.Errorf("release_at is required")
	}
	return payload, nil
}
