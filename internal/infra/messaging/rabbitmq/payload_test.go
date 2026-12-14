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
		SourceFilePath:  "recordings/input.dav",
		TargetFilePath:  "recordings/input.mp4",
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
	if decoded.SourceFilePath != "recordings/input.dav" || decoded.TargetFilePath != "recordings/input.mp4" {
		t.Fatalf("unexpected conversion paths: %+v", decoded)
	}
}

func TestEncodePayloadCompletedCleanupPublishesLogicalTarget(t *testing.T) {
	for _, tc := range []struct {
		kind, source, stored, target string
		generation                   uint64
	}{
		{"recording", "recordings/a.dav", "recordings/.conversion/4/a.mp4", "recordings/a.mp4", 4},
		{"replay", "replays/2026/12/a.DAV", "replays/2026/12/.conversion/12/a.mp4", "replays/2026/12/a.mp4", 12},
		{"recording", "old.dav", "old.mp4", "old.mp4", 0},
	} {
		t.Run(tc.source, func(t *testing.T) {
			job, err := conversioncandidate.New(tc.kind, 7, tc.source, tc.stored)
			if err != nil {
				t.Fatal(err)
			}
			job.ConversionStatus, job.ConversionGeneration, job.SourceFrameRate = "completed", tc.generation, "12/1"
			body, err := encodePayload(job, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			var got conversionJobPayload
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatal(err)
			}
			if got.TargetFilePath != tc.target || got.SourceFilePath != tc.source ||
				got.MediaID != 7 || got.MediaType != tc.kind || got.SourceFrameRate != "12/1" {
				t.Fatalf("unexpected cleanup payload: %+v", got)
			}
		})
	}
}

func TestEncodePayloadRejectsMismatchedConversionTargets(t *testing.T) {
	for _, tc := range []struct {
		name, status, target string
	}{
		{"unrelated target", "completed", "replays/another.mp4"},
		{"other generation", "completed", "replays/.conversion/3/a.mp4"},
		{"other directory", "completed", "elsewhere/.conversion/4/a.mp4"},
		{"other filename", "completed", "replays/.conversion/4/b.mp4"},
		{"unexpected versioned target", "queued", "replays/.conversion/4/a.mp4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := encodePayload(conversioncandidate.Candidate{
				MediaType: conversioncandidate.MediaTypeReplay, MediaID: 7,
				SourceFilePath: "replays/a.dav", TargetFilePath: tc.target,
				ConversionStatus: tc.status, ConversionGeneration: 4,
			}, time.Now())
			if err == nil || body != nil {
				t.Fatalf("published unexpected target: %s", body)
			}
		})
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
