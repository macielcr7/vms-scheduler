package pool

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	grpcengine "github.com/macielcr7/vms-scheduler/internal/infra/service/scheduler/engine/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"
)

// BenchmarkPoolIdleChurn measures retained resources after 2,000 rotating
// addresses, using in-memory gRPC transports to avoid any external connections.
func BenchmarkPoolIdleChurn(b *testing.B) {
	const targetCount = 2000
	listener := bufconn.Listen(4096)
	server := grpc.NewServer()
	healthpb.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	b.Cleanup(server.Stop)

	dial := func(ctx context.Context, addr string) (grpcengine.RawClient, closer, error) {
		conn, err := grpc.NewClient("passthrough:///"+addr,
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return listener.DialContext(ctx)
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			return nil, nil, err
		}
		checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if _, err := healthpb.NewHealthClient(conn).Check(checkCtx, &healthpb.HealthCheckRequest{}); err != nil {
			_ = conn.Close()
			return nil, nil, err
		}
		return rawClientStub{}, conn, nil
	}

	var beforeBytes, afterBytes int64
	var beforeGoroutines, afterGoroutines int
	for b.Loop() {
		p := newPool(time.Hour, nil, dial)
		runtime.GC()
		var baseline, populated, reclaimed runtime.MemStats
		runtime.ReadMemStats(&baseline)
		baselineGoroutines := runtime.NumGoroutine()
		for index := range targetCount {
			_, release, err := p.Acquire(b.Context(), fmt.Sprintf("engine-%d:50052", index))
			if err != nil {
				_ = p.Close()
				b.Fatal(err)
			}
			release()
		}
		runtime.GC()
		runtime.ReadMemStats(&populated)
		beforeGoroutines += max(0, runtime.NumGoroutine()-baselineGoroutines)
		beforeBytes += max(0, int64(populated.HeapAlloc)-int64(baseline.HeapAlloc))
		if err := p.removeIdle(time.Now().Add(2 * time.Hour)); err != nil {
			_ = p.Close()
			b.Fatal(err)
		}
		p.mu.Lock()
		remaining := len(p.entries)
		p.mu.Unlock()
		if remaining != 0 {
			_ = p.Close()
			b.Fatalf("retained %d expired targets", remaining)
		}
		deadline := time.Now().Add(3 * time.Second)
		for runtime.NumGoroutine() > baselineGoroutines && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		runtime.GC()
		runtime.ReadMemStats(&reclaimed)
		afterGoroutines += max(0, runtime.NumGoroutine()-baselineGoroutines)
		afterBytes += max(0, int64(reclaimed.HeapAlloc)-int64(baseline.HeapAlloc))
		if err := p.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(targetCount, "conns_before")
	b.ReportMetric(0, "conns_after")
	b.ReportMetric(float64(beforeBytes)/float64(b.N), "heap_B_before")
	b.ReportMetric(float64(afterBytes)/float64(b.N), "heap_B_after")
	b.ReportMetric(float64(beforeGoroutines)/float64(b.N), "goroutines_before")
	b.ReportMetric(float64(afterGoroutines)/float64(b.N), "goroutines_after")
}
