package grpcdb

import (
	"context"
	"testing"

	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	corepb "github.com/macielcr7/vms-proto-go/gen/database/core"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/grpc"
)

type fakeCoreClient struct {
	listActiveDvrsReq  *corepb.ListActiveDvrsRequest
	listActiveDvrsResp *corepb.ListActiveDvrsResponse
	listActiveDvrsErr  error
	getDvrReq          *corepb.GetDvrRequest
	getDvrResp         *corepb.GetDvrResponse
	getDvrErr          error
	getCameraReq       *corepb.GetCameraRequest
	getCameraResp      *corepb.GetCameraResponse
	getCameraErr       error
	listCamerasReq     *corepb.ListCamerasByDvrRequest
	listCamerasResp    *corepb.ListCamerasByDvrResponse
	listCamerasErr     error
}

func (f *fakeCoreClient) ListActiveDvrs(_ context.Context, in *corepb.ListActiveDvrsRequest, _ ...grpc.CallOption) (*corepb.ListActiveDvrsResponse, error) {
	f.listActiveDvrsReq = in
	return f.listActiveDvrsResp, f.listActiveDvrsErr
}

func (f *fakeCoreClient) GetDvr(_ context.Context, in *corepb.GetDvrRequest, _ ...grpc.CallOption) (*corepb.GetDvrResponse, error) {
	f.getDvrReq = in
	return f.getDvrResp, f.getDvrErr
}

func (f *fakeCoreClient) GetCamera(_ context.Context, in *corepb.GetCameraRequest, _ ...grpc.CallOption) (*corepb.GetCameraResponse, error) {
	f.getCameraReq = in
	return f.getCameraResp, f.getCameraErr
}

func (f *fakeCoreClient) ListCamerasByDvr(_ context.Context, in *corepb.ListCamerasByDvrRequest, _ ...grpc.CallOption) (*corepb.ListCamerasByDvrResponse, error) {
	f.listCamerasReq = in
	return f.listCamerasResp, f.listCamerasErr
}

func TestNewCatalogRepository_AssignsClient(t *testing.T) {
	client := &grpcdbshared.Client{}
	repo := NewCatalogRepository(client)
	if repo == nil || repo.client != client {
		t.Fatalf("repo = %#v", repo)
	}
}

func TestGetDvrRuntime_RequiresCoreClient(t *testing.T) {
	repo := NewCatalogRepository(&grpcdbshared.Client{})

	_, err := repo.GetDvrRuntime(context.Background(), requestcontext.RequestContext{}, 7)
	if err == nil || err.Error() != "core client is required" {
		t.Fatalf("err = %v", err)
	}
}

func TestGetDvrRuntime_MapsResponse(t *testing.T) {
	client := &fakeCoreClient{
		getDvrResp: &corepb.GetDvrResponse{
			Dvr: &corepb.Dvr{
				Id:              7,
				Name:            " DVR A ",
				Status:          commonpb.DvrStatus_DVR_STATUS_ACTIVE,
				IpAddress:       " 10.0.0.1 ",
				Port:            37777,
				Username:        " admin ",
				Password:        " secret ",
				Manufacturer:    " HIKVISION ",
				Model:           " DS-7200 ",
				SerialNumber:    " sn-1 ",
				FirmwareVersion: " v1 ",
			},
		},
	}
	repo := NewCatalogRepository(&grpcdbshared.Client{Core: client})

	got, err := repo.GetDvrRuntime(context.Background(), requestcontext.RequestContext{CorrelationID: " corr "}, 7)
	if err != nil {
		t.Fatalf("GetDvrRuntime() error = %v", err)
	}
	if client.getDvrReq == nil || !client.getDvrReq.GetIncludeCredentials() || client.getDvrReq.GetContext().GetCorrelationId() != "corr" {
		t.Fatalf("request = %#v", client.getDvrReq)
	}
	if got.ID != 7 || got.Name != "DVR A" || got.Status != "active" || got.IPAddress != "10.0.0.1" || got.Username != "admin" || got.Password != "secret" || got.Manufacturer != "hikvision" || got.Model != "DS-7200" || got.SerialNumber != "sn-1" || got.Firmware != "v1" {
		t.Fatalf("runtime = %#v", got)
	}
}

func TestGetCamera_MapsResponse(t *testing.T) {
	client := &fakeCoreClient{
		getCameraResp: &corepb.GetCameraResponse{
			Camera: &corepb.Camera{
				Id:                      9,
				DvrId:                   7,
				Channel:                 2,
				Name:                    " Cam 2 ",
				StreamType:              commonpb.StreamType_STREAM_TYPE_SUB,
				Status:                  commonpb.CameraStatus_CAMERA_STATUS_OFFLINE,
				Model:                   " Dome ",
				RecordingEnabled:        true,
				StreamingEnabled:        true,
				ContinuousStreamEnabled: false,
			},
		},
	}
	repo := NewCatalogRepository(&grpcdbshared.Client{Core: client})

	got, err := repo.GetCamera(context.Background(), requestcontext.RequestContext{}, 9)
	if err != nil {
		t.Fatalf("GetCamera() error = %v", err)
	}
	if client.getCameraReq == nil || client.getCameraReq.GetCameraId() != 9 {
		t.Fatalf("request = %#v", client.getCameraReq)
	}
	if got.ID != 9 || got.DvrID != 7 || got.Channel != 2 || got.Name != "Cam 2" || got.StreamType != "sub" || got.Status != "offline" || got.Model != "Dome" || !got.RecordingEnabled || !got.StreamingEnabled || got.ContinuousStreamEnabled {
		t.Fatalf("camera = %#v", got)
	}
}

func TestListActiveDvrs_MapsResponse(t *testing.T) {
	client := &fakeCoreClient{
		listActiveDvrsResp: &corepb.ListActiveDvrsResponse{
			Dvrs: []*corepb.Dvr{
				{
					Id:              7,
					Name:            " DVR A ",
					Status:          commonpb.DvrStatus_DVR_STATUS_OFFLINE,
					IpAddress:       " 10.0.0.1 ",
					Manufacturer:    " HIKVISION ",
					Model:           " DS-7200 ",
					SerialNumber:    " sn-1 ",
					FirmwareVersion: " v1 ",
				},
			},
		},
	}
	repo := NewCatalogRepository(&grpcdbshared.Client{Core: client})

	got, err := repo.ListActiveDvrs(context.Background(), requestcontext.RequestContext{CorrelationID: " corr "})
	if err != nil {
		t.Fatalf("ListActiveDvrs() error = %v", err)
	}
	if client.listActiveDvrsReq == nil || client.listActiveDvrsReq.GetIncludeCredentials() || client.listActiveDvrsReq.GetContext().GetCorrelationId() != "corr" {
		t.Fatalf("request = %#v", client.listActiveDvrsReq)
	}
	if len(got) != 1 || got[0].Name != "DVR A" || got[0].Status != "offline" || got[0].Manufacturer != "hikvision" || got[0].Firmware != "v1" {
		t.Fatalf("dvrs = %#v", got)
	}
}

func TestListCamerasByDvr_MapsResponse(t *testing.T) {
	client := &fakeCoreClient{
		listCamerasResp: &corepb.ListCamerasByDvrResponse{
			Cameras: []*corepb.Camera{
				{
					Id:                      11,
					DvrId:                   7,
					Channel:                 3,
					Name:                    " Camera 3 ",
					StreamType:              commonpb.StreamType_STREAM_TYPE_MAIN,
					Status:                  commonpb.CameraStatus_CAMERA_STATUS_ACTIVE,
					Model:                   " Bullet ",
					RecordingEnabled:        true,
					StreamingEnabled:        true,
					ContinuousStreamEnabled: true,
				},
			},
		},
	}
	repo := NewCatalogRepository(&grpcdbshared.Client{Core: client})

	got, err := repo.ListCamerasByDvr(context.Background(), requestcontext.RequestContext{}, 7)
	if err != nil {
		t.Fatalf("ListCamerasByDvr() error = %v", err)
	}
	if client.listCamerasReq == nil || client.listCamerasReq.GetDvrId() != 7 {
		t.Fatalf("request = %#v", client.listCamerasReq)
	}
	if len(got) != 1 || got[0].Name != "Camera 3" || got[0].Model != "Bullet" || !got[0].StreamingEnabled || !got[0].ContinuousStreamEnabled {
		t.Fatalf("cameras = %#v", got)
	}
}
