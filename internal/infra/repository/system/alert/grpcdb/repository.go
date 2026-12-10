package grpcdb

import (
	"context"
	"fmt"
	"strings"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

type Repository struct {
	client *grpcdbshared.Client
}

func New(client *grpcdbshared.Client) *Repository {
	return &Repository{client: client}
}

func (r *Repository) Upsert(ctx context.Context, rctx requestcontext.RequestContext, input systemrepo.UpsertAlertInput) error {
	if r.client == nil || r.client.System == nil {
		return fmt.Errorf("system client is required")
	}

	resourceType := strings.TrimSpace(input.ResourceType)
	req := &systempb.UpsertSystemAlertRequest{
		Context:   grpcdbshared.ToCommonRequestContext(rctx),
		AlertType: input.AlertType,
		Severity:  toProtoSeverity(input.Severity),
		Title:     input.Title,
		Message:   input.Message,
		Source:    input.Source,
	}
	if resourceType != "" && input.ResourceID > 0 {
		req.ResourceType = &resourceType
		req.ResourceId = &input.ResourceID
	}
	_, err := r.client.System.UpsertSystemAlert(ctx, req)
	return grpcdbshared.MapGRPCError(err)
}

func toProtoSeverity(value systemrepo.AlertSeverity) systempb.SystemAlertSeverity {
	switch value {
	case systemrepo.AlertSeverityLow:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_LOW
	case systemrepo.AlertSeverityMedium:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_MEDIUM
	case systemrepo.AlertSeverityHigh:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_HIGH
	case systemrepo.AlertSeverityCritical:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_CRITICAL
	default:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_UNSPECIFIED
	}
}

var _ systemrepo.AlertRepository = (*Repository)(nil)
