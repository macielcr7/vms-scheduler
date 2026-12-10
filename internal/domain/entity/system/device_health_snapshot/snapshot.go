package device_health_snapshot

import "strings"

type Source string

const (
	SourceCatalog Source = "catalog"
)

type Snapshot struct {
	ResourceType            string
	ResourceID              uint64
	Name                    string
	Status                  string
	Source                  Source
	Manufacturer            *string
	Model                   *string
	SerialNumber            *string
	FirmwareVersion         *string
	DvrID                   *uint64
	Channel                 *uint32
	RecordingEnabled        *bool
	StreamingEnabled        *bool
	ContinuousStreamEnabled *bool
}

func (s Snapshot) Normalize() Snapshot {
	s.ResourceType = strings.ToLower(strings.TrimSpace(s.ResourceType))
	s.Name = strings.TrimSpace(s.Name)
	s.Status = strings.ToLower(strings.TrimSpace(s.Status))
	s.Source = Source(strings.ToLower(strings.TrimSpace(string(s.Source))))
	s.Manufacturer = trimOptionalString(s.Manufacturer)
	s.Model = trimOptionalString(s.Model)
	s.SerialNumber = trimOptionalString(s.SerialNumber)
	s.FirmwareVersion = trimOptionalString(s.FirmwareVersion)
	return s
}

func trimOptionalString(value *string) *string {
	if value == nil {
		return nil
	}
	trimmed := strings.TrimSpace(*value)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}
