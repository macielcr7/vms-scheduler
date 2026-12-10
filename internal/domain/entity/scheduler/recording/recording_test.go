package recording

import "testing"

func TestRecording_AssignsFields(t *testing.T) {
	recording := Recording{
		ID:       7,
		FilePath: "/tmp/output.raw",
	}

	if recording.ID != 7 || recording.FilePath != "/tmp/output.raw" {
		t.Fatalf("recording = %#v", recording)
	}
}
