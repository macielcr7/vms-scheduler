package cleanup_candidate

import "testing"

func TestCandidateNormalize_NormalizesFields(t *testing.T) {
	got := (Candidate{
		MediaType:        " Recording ",
		OriginalFilePath: " /tmp/input.raw ",
		Mp4FilePath:      " /tmp/output.mp4 ",
	}).Normalize()

	if got.MediaType != "recording" {
		t.Fatalf("MediaType = %q", got.MediaType)
	}
	if got.OriginalFilePath != "/tmp/input.raw" {
		t.Fatalf("OriginalFilePath = %q", got.OriginalFilePath)
	}
	if got.Mp4FilePath != "/tmp/output.mp4" {
		t.Fatalf("Mp4FilePath = %q", got.Mp4FilePath)
	}
}
