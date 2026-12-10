package system

import (
	"context"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
)

type ConfigRepository interface {
	GetValue(ctx context.Context, rctx requestcontext.RequestContext, key string) (string, error)
}
