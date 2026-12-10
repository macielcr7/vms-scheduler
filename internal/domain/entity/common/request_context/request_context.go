package requestcontext

import "strings"

type RequestContext struct {
	CorrelationID  string
	RequestID      string
	IdempotencyKey string
	SourceService  string
}

func (r RequestContext) Normalize() RequestContext {
	r.CorrelationID = strings.TrimSpace(r.CorrelationID)
	r.RequestID = strings.TrimSpace(r.RequestID)
	r.IdempotencyKey = strings.TrimSpace(r.IdempotencyKey)
	r.SourceService = strings.TrimSpace(r.SourceService)
	return r
}
