package requestcontext

import "testing"

func TestRequestContextNormalize_TrimsFields(t *testing.T) {
	got := (RequestContext{
		CorrelationID:  " corr ",
		RequestID:      " req ",
		IdempotencyKey: " key ",
		SourceService:  " scheduler ",
	}).Normalize()

	if got.CorrelationID != "corr" || got.RequestID != "req" || got.IdempotencyKey != "key" || got.SourceService != "scheduler" {
		t.Fatalf("Normalize() = %#v", got)
	}
}
