package conversion_candidate

import (
	"fmt"
	"path/filepath"
	"strings"
)

const (
	MediaTypeRecording = "recording"
	MediaTypeReplay    = "replay"
)

type Candidate struct {
	MediaType            string
	MediaID              uint64
	SourceFilePath       string
	SourceFrameRate      string
	TargetFilePath       string
	ConversionStatus     string
	ConversionGeneration uint64
}

func New(mediaType string, mediaID uint64, sourceFilePath, targetFilePath string) (Candidate, error) {
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	sourceFilePath = strings.TrimSpace(sourceFilePath)
	targetFilePath = strings.TrimSpace(targetFilePath)

	if mediaType != MediaTypeRecording && mediaType != MediaTypeReplay {
		return Candidate{}, fmt.Errorf("invalid media_type")
	}
	if mediaID == 0 {
		return Candidate{}, fmt.Errorf("media_id is required")
	}
	if sourceFilePath == "" {
		return Candidate{}, fmt.Errorf("source_file_path is required")
	}
	if targetFilePath == "" {
		ext := filepath.Ext(sourceFilePath)
		targetFilePath = strings.TrimSuffix(sourceFilePath, ext) + ".mp4"
	}

	return Candidate{
		MediaType:      mediaType,
		MediaID:        mediaID,
		SourceFilePath: sourceFilePath,
		TargetFilePath: targetFilePath,
	}, nil
}
