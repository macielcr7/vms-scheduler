package pool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	leaseentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/lease/dvr_engine_lease"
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
	closeErr error
	closes   atomic.Int32
}

func (c *closerStub) Close() error {
	c.closes.Add(1)
	return c.closeErr
}

func acquire(t *testing.T, p *Pool, address string) func() {
	t.Helper()
	_, release, err := p.Acquire(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	return release
}

func TestSweepKeepsBorrowedConnectionsAndLeaseOwners(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conns := map[string]*closerStub{}
		p := newPool(2*time.Second, func(context.Context) ([]leaseentity.OwnerCount, error) {
			return []leaseentity.OwnerCount{{OwnerAddr: "leased:50052", ActiveDvrCount: 1}}, nil
		}, func(_ context.Context, addr string) (grpcengine.RawClient, closer, error) {
			conn := &closerStub{}
			conns[addr] = conn
			return rawClientStub{}, conn, nil
		})
		defer p.Close()

		first := acquire(t, p, "busy:50052")
		second := acquire(t, p, "busy:50052")
		first()
		first()
		acquire(t, p, "leased:50052")()
		acquire(t, p, "idle:50052")()
		old := conns["idle:50052"]
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if old.closes.Load() != 1 || conns["busy:50052"].closes.Load() != 0 || conns["leased:50052"].closes.Load() != 0 {
			t.Fatal("sweep must close only idle connections without active leases")
		}

		acquire(t, p, "idle:50052")()
		if conns["idle:50052"] == old {
			t.Fatal("return to an expired address must create a new connection")
		}
		second()
		time.Sleep(time.Second)
		synctest.Wait()
		if conns["busy:50052"].closes.Load() != 0 {
			t.Fatal("idle lifetime must start when the last borrower releases")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if conns["busy:50052"].closes.Load() != 1 {
			t.Fatal("released idle connection was not closed")
		}
	})
}

func TestSweepRechecksActivityAfterLookingUpOwners(t *testing.T) {
	lookingUp := make(chan struct{})
	resume := make(chan struct{})
	conn := &closerStub{}
	p := newPool(time.Hour, func(ctx context.Context) ([]leaseentity.OwnerCount, error) {
		close(lookingUp)
		select {
		case <-resume:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}, func(context.Context, string) (grpcengine.RawClient, closer, error) {
		return rawClientStub{}, conn, nil
	})
	defer p.Close()

	acquire(t, p, "reused:50052")()
	p.mu.Lock()
	p.entries["reused:50052"].idleSince = time.Now().Add(-2 * time.Hour)
	p.mu.Unlock()
	swept := make(chan error, 1)
	go func() { swept <- p.removeIdle(time.Now()) }()
	<-lookingUp
	acquire(t, p, "reused:50052")()
	close(resume)
	if err := <-swept; err != nil {
		t.Fatal(err)
	}
	if conn.closes.Load() != 0 {
		t.Fatal("sweep closed a connection that was used during the Database lookup")
	}
}

func TestSweepDefersEvictionDuringDatabaseFailure(t *testing.T) {
	const address = "idle:50052"
	dependencyErr := errors.New("Database unavailable")
	conn := &closerStub{}
	p := newPool(time.Hour, func(context.Context) ([]leaseentity.OwnerCount, error) {
		return nil, dependencyErr
	}, func(context.Context, string) (grpcengine.RawClient, closer, error) {
		return rawClientStub{}, conn, nil
	})
	defer p.Close()

	acquire(t, p, address)()
	if err := p.removeIdle(time.Now().Add(2 * time.Hour)); !errors.Is(err, dependencyErr) {
		t.Fatalf("remove idle = %v", err)
	}
	if conn.closes.Load() != 0 {
		t.Fatal("closed a connection without checking active leases")
	}
}

func TestCloseCancelsDialAndRejectsNewBorrowers(t *testing.T) {
	dialing := make(chan struct{})
	dialCanceled := make(chan struct{})
	p := newPool(time.Hour, nil, func(ctx context.Context, _ string) (grpcengine.RawClient, closer, error) {
		close(dialing)
		<-ctx.Done()
		close(dialCanceled)
		return nil, nil, ctx.Err()
	})
	defer p.Close()
	result := make(chan error, 1)
	go func() {
		_, _, err := p.Acquire(t.Context(), "dialing:50052")
		result <- err
	}()
	<-dialing
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-dialCanceled:
	default:
		t.Fatal("close did not wait for the canceled dial")
	}
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("dial error = %v", err)
	}
	if _, _, err := p.Acquire(t.Context(), "idle:50052"); !errors.Is(err, errClosed) {
		t.Fatalf("acquire after close = %v", err)
	}
}

func TestCloseClosesEveryConnectionOnce(t *testing.T) {
	closeErr := errors.New("connection close failed")
	conns := map[string]*closerStub{"first:50052": {closeErr: closeErr}, "second:50052": {}}
	p := newPool(time.Hour, nil, func(_ context.Context, addr string) (grpcengine.RawClient, closer, error) {
		return rawClientStub{}, conns[addr], nil
	})
	defer p.Close()
	for addr := range conns {
		acquire(t, p, addr)()
	}
	for range 2 {
		if err := p.Close(); !errors.Is(err, closeErr) {
			t.Fatalf("close error = %v", err)
		}
	}
	for addr, conn := range conns {
		if conn.closes.Load() != 1 {
			t.Fatalf("%s was closed %d times", addr, conn.closes.Load())
		}
	}
}
