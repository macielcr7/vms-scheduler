package conversion_candidate

import "testing"

func TestNew_DefaultsTargetFilePath(t *testing.T) {
	got, err := New(MediaTypeRecording, 7, "/tmp/input.raw", "")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if got.TargetFilePath != "/tmp/input.mp4" {
		t.Fatalf("TargetFilePath = %q", got.TargetFilePath)
	}
}

func TestNew_ValidatesInput(t *testing.T) {
	_, err := New("invalid", 1, "/tmp/input.raw", "/tmp/output.mp4")
	if err == nil || err.Error() != "invalid media_type" {
		t.Fatalf("err = %v", err)
	}

	_, err = New(MediaTypeReplay, 0, "/tmp/input.raw", "/tmp/output.mp4")
	if err == nil || err.Error() != "media_id is required" {
		t.Fatalf("err = %v", err)
	}
}

func TestJobTargetFilePathRejectsInvalidSourcesAndUnclaimedGeneration(t *testing.T) {
	for _, tc := range []struct{ source, target string }{
		{"../outside.dav", "../outside.mp4"},
		{"/absolute.dav", "/absolute.mp4"},
		{"input.raw", "input.mp4"},
		{"a.dav", ".conversion/0/a.mp4"},
	} {
		c := Candidate{SourceFilePath: tc.source, TargetFilePath: tc.target, ConversionStatus: "completed"}
		if target, err := c.JobTargetFilePath(); err == nil || target != "" {
			t.Errorf("unexpected publication for %+v: target %q, err %v", c, target, err)
		}
	}
}
