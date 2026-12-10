package pool

import (
	"context"
	"sync"
	"time"

	grpcengine "github.com/macielcr7/vms-scheduler/internal/infra/service/scheduler/engine/grpc"
)

type Pool struct {
	dialTimeout time.Duration

	mu      sync.Mutex
	clients map[string]grpcengine.RawClient
	conns   map[string]closer
}

type closer interface {
	Close() error
}

func New(dialTimeout time.Duration) *Pool {
	return &Pool{
		dialTimeout: dialTimeout,
		clients:     make(map[string]grpcengine.RawClient),
		conns:       make(map[string]closer),
	}
}

func (p *Pool) Get(ctx context.Context, addr string) (grpcengine.RawClient, error) {
	p.mu.Lock()
	if client, ok := p.clients[addr]; ok {
		p.mu.Unlock()
		return client, nil
	}
	p.mu.Unlock()

	result, err := grpcengine.Dial(ctx, addr, p.dialTimeout)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if existing, ok := p.clients[addr]; ok {
		_ = result.Conn.Close()
		return existing, nil
	}
	p.clients[addr] = result.Client
	p.conns[addr] = result.Conn
	return result.Client, nil
}

func (p *Pool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var firstErr error
	for addr, conn := range p.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(p.clients, addr)
		delete(p.conns, addr)
	}
	return firstErr
}
