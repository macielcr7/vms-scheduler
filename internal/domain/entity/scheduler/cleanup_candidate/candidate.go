package cleanup_candidate

import "strings"

type Candidate struct {
	MediaType        string
	MediaID          uint64
	OriginalFilePath string
	Mp4FilePath      string
}

func (c Candidate) Normalize() Candidate {
	c.MediaType = strings.ToLower(strings.TrimSpace(c.MediaType))
	c.OriginalFilePath = strings.TrimSpace(c.OriginalFilePath)
	c.Mp4FilePath = strings.TrimSpace(c.Mp4FilePath)
	return c
}
