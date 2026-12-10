package grpcdb

import (
	"time"

	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func ToCommonRequestContext(rctx requestcontext.RequestContext) *commonpb.RequestContext {
	rctx = rctx.Normalize()
	return &commonpb.RequestContext{
		CorrelationId:  rctx.CorrelationID,
		RequestId:      rctx.RequestID,
		IdempotencyKey: rctx.IdempotencyKey,
		SourceService:  rctx.SourceService,
	}
}

func TsToTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime().UTC()
}

func ToStreamTypeString(value commonpb.StreamType) string {
	switch value {
	case commonpb.StreamType_STREAM_TYPE_MAIN:
		return "main"
	case commonpb.StreamType_STREAM_TYPE_SUB:
		return "sub"
	default:
		return ""
	}
}

func ToCameraStatusString(value commonpb.CameraStatus) string {
	switch value {
	case commonpb.CameraStatus_CAMERA_STATUS_ACTIVE:
		return "active"
	case commonpb.CameraStatus_CAMERA_STATUS_INACTIVE:
		return "inactive"
	case commonpb.CameraStatus_CAMERA_STATUS_ERROR:
		return "error"
	case commonpb.CameraStatus_CAMERA_STATUS_OFFLINE:
		return "offline"
	default:
		return ""
	}
}

func ToDvrStatusString(value commonpb.DvrStatus) string {
	switch value {
	case commonpb.DvrStatus_DVR_STATUS_ACTIVE:
		return "active"
	case commonpb.DvrStatus_DVR_STATUS_INACTIVE:
		return "inactive"
	case commonpb.DvrStatus_DVR_STATUS_ERROR:
		return "error"
	case commonpb.DvrStatus_DVR_STATUS_OFFLINE:
		return "offline"
	default:
		return ""
	}
}

func ToRecordingStatus(value string) commonpb.RecordingStatus {
	switch value {
	case "pending":
		return commonpb.RecordingStatus_RECORDING_STATUS_PENDING
	case "processing":
		return commonpb.RecordingStatus_RECORDING_STATUS_PROCESSING
	case "completed":
		return commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED
	case "failed":
		return commonpb.RecordingStatus_RECORDING_STATUS_FAILED
	default:
		return commonpb.RecordingStatus_RECORDING_STATUS_UNSPECIFIED
	}
}

func ToConversionStatus(value string) commonpb.ConversionStatus {
	switch value {
	case "pending":
		return commonpb.ConversionStatus_CONVERSION_STATUS_PENDING
	case "queued":
		return commonpb.ConversionStatus_CONVERSION_STATUS_QUEUED
	case "converting":
		return commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING
	case "completed":
		return commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED
	case "failed":
		return commonpb.ConversionStatus_CONVERSION_STATUS_FAILED
	case "skipped":
		return commonpb.ConversionStatus_CONVERSION_STATUS_SKIPPED
	default:
		return commonpb.ConversionStatus_CONVERSION_STATUS_UNSPECIFIED
	}
}
