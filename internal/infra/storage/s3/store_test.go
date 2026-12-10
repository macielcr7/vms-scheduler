package s3

import "testing"

func TestObjectKey(t *testing.T) {
	store := &Store{prefix: "media/prod"}
	got, err := store.objectKey("replays/2026/03/09/replay_10.mp4")
	if err != nil {
		t.Fatalf("objectKey() err=%v", err)
	}
	if want := "media/prod/replays/2026/03/09/replay_10.mp4"; got != want {
		t.Fatalf("objectKey()=%q want %q", got, want)
	}
}

func TestCleanRelativePathRejectsAbsolute(t *testing.T) {
	if _, err := cleanRelativePath("/tmp/x"); err == nil {
		t.Fatalf("expected absolute path to fail")
	}
}
