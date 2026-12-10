package pool

import (
	"context"
	"errors"
	"testing"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
	grpcengine "github.com/macielcr7/vms-scheduler/internal/infra/service/scheduler/engine/grpc"
)

type rawClientStub struct{}

func (rawClientStub) StartRecordRaw(context.Context, requestcontext.RequestContext, schedulersvc.StartRecordInput) (grpcengine.StartRecordResult, error) {
	return grpcengine.StartRecordResult{}, nil
}

func (rawClientStub) DownloadReplayRaw(context.Context, requestcontext.RequestContext, schedulersvc.DownloadReplayInput) (grpcengine.DownloadReplayResult, error) {
	return grpcengine.DownloadReplayResult{}, nil
}

type closerStub struct {
	err    error
	closed bool
}

func (c *closerStub) Close() error {
	c.closed = true
	return c.err
}

func TestNew_InitializesMaps(t *testing.T) {
	t.Parallel()

	pool := New(time.Second)
	if pool == nil || pool.clients == nil || pool.conns == nil {
		t.Fatalf("pool=%+v", pool)
	}
}

func TestPool_Get_ReturnsCachedClient(t *testing.T) {
	t.Parallel()

	cached := rawClientStub{}
	pool := New(time.Second)
	pool.clients["engine-1:50052"] = cached

	client, err := pool.Get(context.Background(), "engine-1:50052")
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if client != cached {
		t.Fatalf("client=%v want=%v", client, cached)
	}
}

func TestPool_Close_ClosesAllAndReturnsFirstError(t *testing.T) {
	t.Parallel()

	first := &closerStub{err: errors.New("boom")}
	second := &closerStub{}
	pool := New(time.Second)
	pool.clients["engine-1:50052"] = rawClientStub{}
	pool.clients["engine-2:50052"] = rawClientStub{}
	pool.conns["engine-1:50052"] = first
	pool.conns["engine-2:50052"] = second

	err := pool.Close()
	if err == nil || err.Error() != "boom" {
		t.Fatalf("err=%v", err)
	}
	if !first.closed || !second.closed {
		t.Fatalf("first=%v second=%v", first.closed, second.closed)
	}
	if len(pool.clients) != 0 || len(pool.conns) != 0 {
		t.Fatalf("pool not cleared: clients=%d conns=%d", len(pool.clients), len(pool.conns))
	}
}
