package systemconfig

import (
	"context"
	"errors"
	"testing"
	"time"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	"google.golang.org/grpc"
)

type systemClientStub struct {
	systempb.VmsDatabaseSystemServiceClient
	values map[string]string
	err    error
}

func (s systemClientStub) GetSystemConfigValue(_ context.Context, in *systempb.GetSystemConfigValueRequest, _ ...grpc.CallOption) (*systempb.GetSystemConfigValueResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &systempb.GetSystemConfigValueResponse{
		Key:   in.GetKey(),
		Value: s.values[in.GetKey()],
	}, nil
}

func (s systemClientStub) SetSystemConfigValue(context.Context, *systempb.SetSystemConfigValueRequest, ...grpc.CallOption) (*systempb.SetSystemConfigValueResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) UpsertSystemAlert(context.Context, *systempb.UpsertSystemAlertRequest, ...grpc.CallOption) (*systempb.UpsertSystemAlertResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) ListSystemAlerts(context.Context, *systempb.ListSystemAlertsRequest, ...grpc.CallOption) (*systempb.ListSystemAlertsResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) CountSystemAlerts(context.Context, *systempb.CountSystemAlertsRequest, ...grpc.CallOption) (*systempb.CountSystemAlertsResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) ListSystemDeviceHealthEvents(context.Context, *systempb.ListSystemDeviceHealthEventsRequest, ...grpc.CallOption) (*systempb.ListSystemDeviceHealthEventsResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) AcknowledgeSystemAlert(context.Context, *systempb.AcknowledgeSystemAlertRequest, ...grpc.CallOption) (*systempb.AcknowledgeSystemAlertResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) ResolveSystemAlert(context.Context, *systempb.ResolveSystemAlertRequest, ...grpc.CallOption) (*systempb.ResolveSystemAlertResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) RecordSystemExternalEvent(context.Context, *systempb.RecordSystemExternalEventRequest, ...grpc.CallOption) (*systempb.RecordSystemExternalEventResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) ListSystemEvents(context.Context, *systempb.ListSystemEventsRequest, ...grpc.CallOption) (*systempb.ListSystemEventsResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) ListSystemEventAcknowledgements(context.Context, *systempb.ListSystemEventAcknowledgementsRequest, ...grpc.CallOption) (*systempb.ListSystemEventAcknowledgementsResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) AcknowledgeSystemEvent(context.Context, *systempb.AcknowledgeSystemEventRequest, ...grpc.CallOption) (*systempb.AcknowledgeSystemEventResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) ResolveSystemEvent(context.Context, *systempb.ResolveSystemEventRequest, ...grpc.CallOption) (*systempb.ResolveSystemEventResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) UpsertSystemDeviceHealthSnapshots(context.Context, *systempb.UpsertSystemDeviceHealthSnapshotsRequest, ...grpc.CallOption) (*systempb.UpsertSystemDeviceHealthSnapshotsResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) GetSystemDeviceHealthSnapshots(context.Context, *systempb.GetSystemDeviceHealthSnapshotsRequest, ...grpc.CallOption) (*systempb.GetSystemDeviceHealthSnapshotsResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) ListSystemWebhookEndpoints(context.Context, *systempb.ListSystemWebhookEndpointsRequest, ...grpc.CallOption) (*systempb.ListSystemWebhookEndpointsResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) CreateSystemWebhookEndpoint(context.Context, *systempb.CreateSystemWebhookEndpointRequest, ...grpc.CallOption) (*systempb.CreateSystemWebhookEndpointResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) UpdateSystemWebhookEndpoint(context.Context, *systempb.UpdateSystemWebhookEndpointRequest, ...grpc.CallOption) (*systempb.UpdateSystemWebhookEndpointResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) DeleteSystemWebhookEndpoint(context.Context, *systempb.DeleteSystemWebhookEndpointRequest, ...grpc.CallOption) (*systempb.DeleteSystemWebhookEndpointResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) ListSystemWebhookDeliveries(context.Context, *systempb.ListSystemWebhookDeliveriesRequest, ...grpc.CallOption) (*systempb.ListSystemWebhookDeliveriesResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) TestSystemWebhookEndpoint(context.Context, *systempb.TestSystemWebhookEndpointRequest, ...grpc.CallOption) (*systempb.TestSystemWebhookEndpointResponse, error) {
	return nil, errors.New("unexpected")
}
func (s systemClientStub) RetrySystemWebhookDelivery(context.Context, *systempb.RetrySystemWebhookDeliveryRequest, ...grpc.CallOption) (*systempb.RetrySystemWebhookDeliveryResponse, error) {
	return nil, errors.New("unexpected")
}

func TestEngineDrainProviderUsesDynamicOverlay(t *testing.T) {
	provider := NewEngineDrainProvider(systemClientStub{
		values: map[string]string{
			engineDrainingEngineIDsKey: "engine-b",
			engineDrainingPodNamesKey:  "pod-b",
		},
	}, time.Minute, []string{"engine-a"}, []string{"pod-a"})

	engineIDs, podNames := provider.DrainingTargets(context.Background())
	if len(engineIDs) != 2 || engineIDs[0] != "engine-a" || engineIDs[1] != "engine-b" {
		t.Fatalf("unexpected engineIDs=%v", engineIDs)
	}
	if len(podNames) != 2 || podNames[0] != "pod-a" || podNames[1] != "pod-b" {
		t.Fatalf("unexpected podNames=%v", podNames)
	}
}

var _ systempb.VmsDatabaseSystemServiceClient = systemClientStub{}

func (s systemClientStub) ReportDeviceConnectivity(context.Context, *systempb.ReportDeviceConnectivityRequest, ...grpc.CallOption) (*systempb.ReportDeviceConnectivityResponse, error) {
	return &systempb.ReportDeviceConnectivityResponse{}, nil
}

func (s systemClientStub) ReportDeviceStorage(context.Context, *systempb.ReportDeviceStorageRequest, ...grpc.CallOption) (*systempb.ReportDeviceStorageResponse, error) {
	return &systempb.ReportDeviceStorageResponse{}, nil
}

func (s systemClientStub) ReportDeviceVideoQuality(context.Context, *systempb.ReportDeviceConnectivityRequest, ...grpc.CallOption) (*systempb.ReportDeviceConnectivityResponse, error) {
	return &systempb.ReportDeviceConnectivityResponse{}, nil
}
