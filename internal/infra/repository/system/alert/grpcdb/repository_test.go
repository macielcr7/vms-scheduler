package grpcdb

import (
	"context"
	"testing"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/grpc"
)

type fakeSystemClient struct {
	systempb.VmsDatabaseSystemServiceClient
	upsertReq *systempb.UpsertSystemAlertRequest
	upsertErr error
}

func (f *fakeSystemClient) GetSystemConfigValue(context.Context, *systempb.GetSystemConfigValueRequest, ...grpc.CallOption) (*systempb.GetSystemConfigValueResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) SetSystemConfigValue(context.Context, *systempb.SetSystemConfigValueRequest, ...grpc.CallOption) (*systempb.SetSystemConfigValueResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) UpsertSystemAlert(_ context.Context, in *systempb.UpsertSystemAlertRequest, _ ...grpc.CallOption) (*systempb.UpsertSystemAlertResponse, error) {
	f.upsertReq = in
	return &systempb.UpsertSystemAlertResponse{}, f.upsertErr
}

func (f *fakeSystemClient) ListSystemAlerts(context.Context, *systempb.ListSystemAlertsRequest, ...grpc.CallOption) (*systempb.ListSystemAlertsResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) CountSystemAlerts(context.Context, *systempb.CountSystemAlertsRequest, ...grpc.CallOption) (*systempb.CountSystemAlertsResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) ListSystemDeviceHealthEvents(context.Context, *systempb.ListSystemDeviceHealthEventsRequest, ...grpc.CallOption) (*systempb.ListSystemDeviceHealthEventsResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) AcknowledgeSystemAlert(context.Context, *systempb.AcknowledgeSystemAlertRequest, ...grpc.CallOption) (*systempb.AcknowledgeSystemAlertResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) ResolveSystemAlert(context.Context, *systempb.ResolveSystemAlertRequest, ...grpc.CallOption) (*systempb.ResolveSystemAlertResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) RecordSystemExternalEvent(context.Context, *systempb.RecordSystemExternalEventRequest, ...grpc.CallOption) (*systempb.RecordSystemExternalEventResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) ListSystemEvents(context.Context, *systempb.ListSystemEventsRequest, ...grpc.CallOption) (*systempb.ListSystemEventsResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) ListSystemEventAcknowledgements(context.Context, *systempb.ListSystemEventAcknowledgementsRequest, ...grpc.CallOption) (*systempb.ListSystemEventAcknowledgementsResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) AcknowledgeSystemEvent(context.Context, *systempb.AcknowledgeSystemEventRequest, ...grpc.CallOption) (*systempb.AcknowledgeSystemEventResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) ResolveSystemEvent(context.Context, *systempb.ResolveSystemEventRequest, ...grpc.CallOption) (*systempb.ResolveSystemEventResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) UpsertSystemDeviceHealthSnapshots(context.Context, *systempb.UpsertSystemDeviceHealthSnapshotsRequest, ...grpc.CallOption) (*systempb.UpsertSystemDeviceHealthSnapshotsResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) GetSystemDeviceHealthSnapshots(context.Context, *systempb.GetSystemDeviceHealthSnapshotsRequest, ...grpc.CallOption) (*systempb.GetSystemDeviceHealthSnapshotsResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) ListSystemWebhookEndpoints(context.Context, *systempb.ListSystemWebhookEndpointsRequest, ...grpc.CallOption) (*systempb.ListSystemWebhookEndpointsResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) CreateSystemWebhookEndpoint(context.Context, *systempb.CreateSystemWebhookEndpointRequest, ...grpc.CallOption) (*systempb.CreateSystemWebhookEndpointResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) UpdateSystemWebhookEndpoint(context.Context, *systempb.UpdateSystemWebhookEndpointRequest, ...grpc.CallOption) (*systempb.UpdateSystemWebhookEndpointResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) DeleteSystemWebhookEndpoint(context.Context, *systempb.DeleteSystemWebhookEndpointRequest, ...grpc.CallOption) (*systempb.DeleteSystemWebhookEndpointResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) ListSystemWebhookDeliveries(context.Context, *systempb.ListSystemWebhookDeliveriesRequest, ...grpc.CallOption) (*systempb.ListSystemWebhookDeliveriesResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) TestSystemWebhookEndpoint(context.Context, *systempb.TestSystemWebhookEndpointRequest, ...grpc.CallOption) (*systempb.TestSystemWebhookEndpointResponse, error) {
	return nil, nil
}

func (f *fakeSystemClient) RetrySystemWebhookDelivery(context.Context, *systempb.RetrySystemWebhookDeliveryRequest, ...grpc.CallOption) (*systempb.RetrySystemWebhookDeliveryResponse, error) {
	return nil, nil
}

func TestNew_AssignsClient(t *testing.T) {
	client := &grpcdbshared.Client{}
	repo := New(client)
	if repo == nil || repo.client != client {
		t.Fatalf("repo = %#v", repo)
	}
}

func TestUpsert_RequiresSystemClient(t *testing.T) {
	repo := New(&grpcdbshared.Client{})

	err := repo.Upsert(context.Background(), requestcontext.RequestContext{}, systemrepo.UpsertAlertInput{})
	if err == nil || err.Error() != "system client is required" {
		t.Fatalf("err = %v", err)
	}
}

func TestUpsert_MapsRequest(t *testing.T) {
	client := &fakeSystemClient{}
	repo := New(&grpcdbshared.Client{System: client})

	err := repo.Upsert(context.Background(), requestcontext.RequestContext{
		CorrelationID: " corr ",
	}, systemrepo.UpsertAlertInput{
		AlertType:    "ENGINE_REBALANCE_RECOMMENDED",
		Severity:     systemrepo.AlertSeverityHigh,
		Title:        "rebalance",
		Message:      "skew detected",
		Source:       "vms-scheduler",
		ResourceType: "engine",
		ResourceID:   7,
	})
	if err != nil {
		t.Fatalf("Upsert() error = %v", err)
	}
	if client.upsertReq == nil {
		t.Fatalf("upsertReq = nil")
	}
	if client.upsertReq.GetContext().GetCorrelationId() != "corr" {
		t.Fatalf("context = %#v", client.upsertReq.GetContext())
	}
	if client.upsertReq.GetSeverity() != systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_HIGH {
		t.Fatalf("severity = %v", client.upsertReq.GetSeverity())
	}
	if client.upsertReq.GetResourceType() != "engine" || client.upsertReq.GetResourceId() != 7 {
		t.Fatalf("request = %#v", client.upsertReq)
	}
}

func TestToProtoSeverity_MapsKnownValues(t *testing.T) {
	if got := toProtoSeverity(systemrepo.AlertSeverityCritical); got != systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_CRITICAL {
		t.Fatalf("toProtoSeverity() = %v", got)
	}
	if got := toProtoSeverity(systemrepo.AlertSeverity("unknown")); got != systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_UNSPECIFIED {
		t.Fatalf("toProtoSeverity() = %v", got)
	}
}

func (f *fakeSystemClient) ReportDeviceConnectivity(context.Context, *systempb.ReportDeviceConnectivityRequest, ...grpc.CallOption) (*systempb.ReportDeviceConnectivityResponse, error) {
	return &systempb.ReportDeviceConnectivityResponse{}, nil
}

func (f *fakeSystemClient) ReportDeviceStorage(context.Context, *systempb.ReportDeviceStorageRequest, ...grpc.CallOption) (*systempb.ReportDeviceStorageResponse, error) {
	return &systempb.ReportDeviceStorageResponse{}, nil
}

func (f *fakeSystemClient) ReportDeviceVideoQuality(context.Context, *systempb.ReportDeviceConnectivityRequest, ...grpc.CallOption) (*systempb.ReportDeviceConnectivityResponse, error) {
	return &systempb.ReportDeviceConnectivityResponse{}, nil
}
