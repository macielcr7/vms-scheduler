package runtime

import "strings"

type Dvr struct {
	ID           uint64
	Name         string
	Status       string
	IPAddress    string
	Port         uint32
	Username     string
	Password     string
	Manufacturer string
	Model        string
	SerialNumber string
	Firmware     string
}

func (d Dvr) Normalize() Dvr {
	d.Name = strings.TrimSpace(d.Name)
	d.Status = strings.ToLower(strings.TrimSpace(d.Status))
	d.IPAddress = strings.TrimSpace(d.IPAddress)
	d.Username = strings.TrimSpace(d.Username)
	d.Password = strings.TrimSpace(d.Password)
	d.Manufacturer = strings.ToLower(strings.TrimSpace(d.Manufacturer))
	d.Model = strings.TrimSpace(d.Model)
	d.SerialNumber = strings.TrimSpace(d.SerialNumber)
	d.Firmware = strings.TrimSpace(d.Firmware)
	return d
}

type Camera struct {
	ID                      uint64
	DvrID                   uint64
	Channel                 uint32
	Name                    string
	StreamType              string
	Status                  string
	Model                   string
	RecordingEnabled        bool
	StreamingEnabled        bool
	ContinuousStreamEnabled bool
}

func (c Camera) Normalize() Camera {
	c.Name = strings.TrimSpace(c.Name)
	c.StreamType = strings.ToLower(strings.TrimSpace(c.StreamType))
	c.Status = strings.ToLower(strings.TrimSpace(c.Status))
	c.Model = strings.TrimSpace(c.Model)
	return c
}
