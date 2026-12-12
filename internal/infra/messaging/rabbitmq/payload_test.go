package rabbitmq

import (
	"encoding/json"
	"testing"
	"time"

	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

func TestEncodePayload_EncodesCandidate(t *testing.T) {
	now := time.Date(2026, 3, 14, 10, 0, 0, 0, time.UTC)
	payload, err := encodePayload(conversioncandidate.Candidate{
		MediaType:       conversioncandidate.MediaTypeRecording,
		MediaID:         7,
		SourceFilePath:  "/tmp/input.raw",
		TargetFilePath:  "/tmp/output.mp4",
		SourceFrameRate: "12000/1001",
	}, now)
	if err != nil {
		t.Fatalf("encodePayload() error = %v", err)
	}

	var decoded conversionJobPayload
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.JobID == "" || decoded.MediaType != conversioncandidate.MediaTypeRecording || decoded.MediaID != 7 {
		t.Fatalf("decoded = %#v", decoded)
	}
	if decoded.RequestedAt != now.Format(time.RFC3339) {
		t.Fatalf("RequestedAt = %q", decoded.RequestedAt)
	}
	if decoded.SourceFrameRate != "12000/1001" {
		t.Fatalf("SourceFrameRate = %q", decoded.SourceFrameRate)
	}
}

func TestEncodePayload_ValidatesCandidate(t *testing.T) {
	_, err := encodePayload(conversioncandidate.Candidate{}, time.Now())
	if err == nil || err.Error() != `invalid media type: ""` {
		t.Fatalf("err = %v", err)
	}
}

func TestEncodePeriodRecordingPayload_EncodesJob(t *testing.T) {
	now := time.Date(2026, 3, 20, 12, 0, 0, 0, time.UTC)
	payload, err := encodePeriodRecordingPayload(schedulersvc.PeriodRecordingJob{
		PeriodRecordingID: 17,
		ReleaseAt:         now.Add(59 * time.Second),
		CorrelationID:     "corr-1",
	}, now)
	if err != nil {
		t.Fatalf("encodePeriodRecordingPayload() error = %v", err)
	}

	decoded, err := decodePeriodRecordingPayload(payload)
	if err != nil {
		t.Fatalf("decodePeriodRecordingPayload() error = %v", err)
	}
	if decoded.PeriodRecordingID != 17 || decoded.CorrelationID != "corr-1" {
		t.Fatalf("decoded = %#v", decoded)
	}
}

func TestEncodePeriodRecordingPayload_ValidatesJob(t *testing.T) {
	_, err := encodePeriodRecordingPayload(schedulersvc.PeriodRecordingJob{}, time.Now())
	if err == nil || err.Error() != "period_recording_id is required" {
		t.Fatalf("err = %v", err)
	}
}

func TestDecodePeriodRecordingPayload_ValidatesBody(t *testing.T) {
	body, err := json.Marshal(map[string]any{"period_recording_id": 10})
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	_, err = decodePeriodRecordingPayload(body)
	if err == nil || err.Error() != "release_at is required" {
		t.Fatalf("err = %v", err)
	}
}
