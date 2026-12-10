package runtime

import "testing"

func TestDvrNormalize(t *testing.T) {
	t.Parallel()

	got := (Dvr{
		Name:         " DVR Principal ",
		Status:       " ACTIVE ",
		IPAddress:    " 10.0.0.7 ",
		Username:     " admin ",
		Password:     " secret ",
		Manufacturer: " HIKVISION ",
		Model:        " DS-7108 ",
		SerialNumber: " SN-1 ",
		Firmware:     " V1 ",
	}).Normalize()

	if got.Name != "DVR Principal" || got.Status != "active" || got.IPAddress != "10.0.0.7" || got.Username != "admin" || got.Password != "secret" {
		t.Fatalf("dvr=%+v", got)
	}
	if got.Manufacturer != "hikvision" || got.Model != "DS-7108" || got.SerialNumber != "SN-1" || got.Firmware != "V1" {
		t.Fatalf("dvr=%+v", got)
	}
}

func TestCameraNormalize(t *testing.T) {
	t.Parallel()

	got := (Camera{
		Name:       " Camera 1 ",
		StreamType: " Main ",
		Status:     " ONLINE ",
		Model:      " Dome ",
	}).Normalize()

	if got.Name != "Camera 1" || got.StreamType != "main" || got.Status != "online" || got.Model != "Dome" {
		t.Fatalf("camera=%+v", got)
	}
}
