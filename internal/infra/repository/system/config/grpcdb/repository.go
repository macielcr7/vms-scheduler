package grpcdb

import (
	"context"
	"fmt"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
)

type Repository struct {
	client *grpcdbshared.Client
}

func New(client *grpcdbshared.Client) *Repository {
	return &Repository{client: client}
}

func (r *Repository) GetValue(ctx context.Context, rctx requestcontext.RequestContext, key string) (string, error) {
	if r.client == nil || r.client.System == nil {
		return "", fmt.Errorf("system client is required")
	}

	resp, err := r.client.System.GetSystemConfigValue(ctx, &systempb.GetSystemConfigValueRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx),
		Key:     key,
	})
	if err != nil {
		return "", grpcdbshared.MapGRPCError(err)
	}
	return resp.GetValue(), nil
}

var _ systemrepo.ConfigRepository = (*Repository)(nil)
