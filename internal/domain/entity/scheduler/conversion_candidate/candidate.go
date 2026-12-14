package conversion_candidate

import (
	"fmt"
	"path"
	"strconv"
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
		targetFilePath = logicalTarget(sourceFilePath)
	}

	return Candidate{
		MediaType:      mediaType,
		MediaID:        mediaID,
		SourceFilePath: sourceFilePath,
		TargetFilePath: targetFilePath,
	}, nil
}

func logicalTarget(source string) string {
	return strings.TrimSuffix(source, path.Ext(source)) + ".mp4"
}

// JobTargetFilePath returns the logical MP4 path required by Convert.
// The observed path remains available to the reconciliation storage probes.
func (c Candidate) JobTargetFilePath() (string, error) {
	source := path.Clean(c.SourceFilePath)
	if path.IsAbs(source) || strings.HasPrefix(source, "../") || !strings.EqualFold(path.Ext(source), ".dav") {
		return "", fmt.Errorf("source_file_path must reference a relative DAV file")
	}
	target := logicalTarget(source)
	if c.TargetFilePath == target {
		return target, nil
	}
	// Completed cleanup can refer to the winning generation in storage.
	// Never redirect a different artifact or an obsolete generation.
	if c.ConversionStatus == "completed" && c.ConversionGeneration > 0 {
		stored := path.Join(path.Dir(target), ".conversion", strconv.FormatUint(c.ConversionGeneration, 10), path.Base(target))
		if c.TargetFilePath == stored {
			return target, nil
		}
	}
	return "", fmt.Errorf("target_file_path does not match the source and conversion generation")
}
