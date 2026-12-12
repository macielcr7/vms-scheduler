package pool

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	leaseentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/lease/dvr_engine_lease"
	grpcengine "github.com/macielcr7/vms-scheduler/internal/infra/service/scheduler/engine/grpc"
)

const (
	defaultIdleTTL = 2 * time.Minute
	maxSweepPeriod = 30 * time.Second
	ownerTimeout   = 2 * time.Second
)

var errClosed = errors.New("engine connection pool is closed")

type closer interface {
	Close() error
}

type dialFunc func(context.Context, string) (grpcengine.RawClient, closer, error)
type activeOwnersFunc func(context.Context) ([]leaseentity.OwnerCount, error)

type entry struct {
	client    grpcengine.RawClient
	conn      closer
	borrowers int
	idleSince time.Time
}

// Pool owns one reusable gRPC connection per Engine address.
type Pool struct {
	idleTTL      time.Duration
	dial         dialFunc
	activeOwners activeOwnersFunc
	ctx          context.Context
	cancel       context.CancelFunc
	stopped      chan struct{}

	mu        sync.Mutex
	entries   map[string]*entry
	closed    bool
	dials     sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// New starts idle connection maintenance. The caller closes the pool on shutdown.
func New(dialTimeout, idleTTL time.Duration, activeOwners activeOwnersFunc) *Pool {
	return newPool(idleTTL, activeOwners, func(ctx context.Context, addr string) (grpcengine.RawClient, closer, error) {
		result, err := grpcengine.Dial(ctx, addr, dialTimeout)
		if err != nil {
			return nil, nil, err
		}
		return result.Client, result.Conn, nil
	})
}

func newPool(idleTTL time.Duration, activeOwners activeOwnersFunc, dial dialFunc) *Pool {
	if idleTTL <= 0 {
		idleTTL = defaultIdleTTL
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		idleTTL: idleTTL, dial: dial, activeOwners: activeOwners,
		ctx: ctx, cancel: cancel, stopped: make(chan struct{}), entries: make(map[string]*entry),
	}
	go p.sweep()
	return p
}

// Acquire keeps the client alive until release is called, including during RPCs.
func (p *Pool) Acquire(ctx context.Context, addr string) (grpcengine.RawClient, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, nil, errClosed
	}
	if e := p.entries[addr]; e != nil {
		release := p.borrowLocked(e)
		p.mu.Unlock()
		return e.client, release, nil
	}
	p.dials.Add(1)
	p.mu.Unlock()
	defer p.dials.Done()

	dialCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(p.ctx, cancel)
	defer stop()
	defer cancel()
	client, conn, err := p.dial(dialCtx, addr)
	if err != nil {
		return nil, nil, err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = conn.Close()
		return nil, nil, errClosed
	}
	if err := ctx.Err(); err != nil {
		p.mu.Unlock()
		_ = conn.Close()
		return nil, nil, err
	}
	e := p.entries[addr]
	if e != nil {
		release := p.borrowLocked(e)
		p.mu.Unlock()
		_ = conn.Close()
		return e.client, release, nil
	}
	e = &entry{client: client, conn: conn}
	p.entries[addr] = e
	release := p.borrowLocked(e)
	p.mu.Unlock()
	return client, release, nil
}

func (p *Pool) borrowLocked(e *entry) func() {
	e.borrowers++
	released := false
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if released {
			return
		}
		released = true
		e.borrowers--
		if e.borrowers == 0 {
			e.idleSince = time.Now()
		}
	}
}

func (p *Pool) sweep() {
	defer close(p.stopped)
	ticker := time.NewTicker(max(time.Second, min(p.idleTTL/2, maxSweepPeriod)))
	defer ticker.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case now := <-ticker.C:
			if err := p.removeIdle(now); err != nil && p.ctx.Err() == nil {
				slog.Warn("engine connection pool maintenance failed", "err", err)
			}
		}
	}
}

func (p *Pool) removeIdle(now time.Time) error {
	cutoff := now.Add(-p.idleTTL)
	p.mu.Lock()
	hasIdle := false
	for _, e := range p.entries {
		if e.borrowers == 0 && !e.idleSince.After(cutoff) {
			hasIdle = true
			break
		}
	}
	p.mu.Unlock()
	if !hasIdle {
		return nil
	}

	protected := make(map[string]struct{})
	if p.activeOwners != nil {
		ctx, cancel := context.WithTimeout(p.ctx, ownerTimeout)
		owners, err := p.activeOwners(ctx)
		cancel()
		if err != nil {
			// During a Database outage, retain the entries until ownership is known.
			return err
		}
		for _, owner := range owners {
			if owner.ActiveDvrCount > 0 {
				protected[strings.TrimSpace(owner.OwnerAddr)] = struct{}{}
			}
		}
	}

	p.mu.Lock()
	var removed []closer
	for addr, e := range p.entries {
		if _, keep := protected[addr]; keep || e.borrowers != 0 || e.idleSince.After(cutoff) {
			continue
		}
		delete(p.entries, addr)
		removed = append(removed, e.conn)
	}
	if len(removed) > len(p.entries) {
		// Release the map storage after a large rotation of Engine addresses.
		compacted := make(map[string]*entry, len(p.entries))
		maps.Copy(compacted, p.entries)
		p.entries = compacted
	}
	p.mu.Unlock()
	return closeAll(removed)
}

// Close stops maintenance and closes all connections, including dials in progress.
func (p *Pool) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		entries := p.entries
		p.entries = nil
		p.mu.Unlock()

		p.cancel()
		<-p.stopped
		p.dials.Wait()
		conns := make([]closer, 0, len(entries))
		for _, e := range entries {
			conns = append(conns, e.conn)
		}
		p.closeErr = closeAll(conns)
	})
	return p.closeErr
}

func closeAll(conns []closer) error {
	var first error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
