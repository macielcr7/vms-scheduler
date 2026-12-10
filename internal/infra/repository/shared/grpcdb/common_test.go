package grpcdb

import (
	"testing"
	"time"

	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestToCommonRequestContext_NormalizesFields(t *testing.T) {
	got := ToCommonRequestContext(requestcontext.RequestContext{
		CorrelationID:  " corr ",
		RequestID:      " req ",
		IdempotencyKey: " key ",
		SourceService:  " scheduler ",
	})

	if got.GetCorrelationId() != "corr" || got.GetRequestId() != "req" || got.GetIdempotencyKey() != "key" || got.GetSourceService() != "scheduler" {
		t.Fatalf("context = %#v", got)
	}
}

func TestTsToTime_HandlesNilAndUTC(t *testing.T) {
	if got := TsToTime(nil); !got.IsZero() {
		t.Fatalf("TsToTime(nil) = %v", got)
	}

	expected := time.Date(2026, 3, 14, 12, 0, 0, 0, time.UTC)
	if got := TsToTime(timestamppb.New(expected)); !got.Equal(expected) {
		t.Fatalf("TsToTime() = %v", got)
	}
}

func TestEnumMappers_MapKnownValues(t *testing.T) {
	if got := ToStreamTypeString(commonpb.StreamType_STREAM_TYPE_SUB); got != "sub" {
		t.Fatalf("ToStreamTypeString() = %q", got)
	}
	if got := ToCameraStatusString(commonpb.CameraStatus_CAMERA_STATUS_OFFLINE); got != "offline" {
		t.Fatalf("ToCameraStatusString() = %q", got)
	}
	if got := ToRecordingStatus("completed"); got != commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED {
		t.Fatalf("ToRecordingStatus() = %v", got)
	}
	if got := ToConversionStatus("queued"); got != commonpb.ConversionStatus_CONVERSION_STATUS_QUEUED {
		t.Fatalf("ToConversionStatus() = %v", got)
	}
}
