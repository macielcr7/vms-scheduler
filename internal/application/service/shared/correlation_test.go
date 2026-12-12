package shared

import (
	"context"
	"testing"

	"github.com/google/uuid"
)

func TestNewCorrelationID_ReturnsUUID(t *testing.T) {
	got := NewCorrelationID()
	if _, err := uuid.Parse(got); err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
}

func TestWithCorrelationID_StoresTrimmedValue(t *testing.T) {
	ctx := WithCorrelationID(context.Background(), "  corr-1  ")

	if got := CorrelationIDFromContext(ctx); got != "corr-1" {
		t.Fatalf("CorrelationIDFromContext() = %q", got)
	}
}

func TestWithCorrelationID_IgnoresBlankValue(t *testing.T) {
	ctx := WithCorrelationID(context.Background(), "   ")

	if got := CorrelationIDFromContext(ctx); got != "" {
		t.Fatalf("CorrelationIDFromContext() = %q", got)
	}
}
