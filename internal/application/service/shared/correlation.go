package shared

import (
	"context"
	"strings"

	"github.com/google/uuid"
)

type correlationContextKey string

const correlationIDKey correlationContextKey = "correlation_id"

func NewCorrelationID() string {
	return uuid.NewString()
}

func WithCorrelationID(ctx context.Context, correlationID string) context.Context {
	correlationID = strings.TrimSpace(correlationID)
	if correlationID == "" {
		return ctx
	}
	return context.WithValue(ctx, correlationIDKey, correlationID)
}

func CorrelationIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(correlationIDKey).(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func DetachContext(ctx context.Context) context.Context {
	detached := context.Background()
	if correlationID := CorrelationIDFromContext(ctx); correlationID != "" {
		detached = WithCorrelationID(detached, correlationID)
	}
	return detached
}
