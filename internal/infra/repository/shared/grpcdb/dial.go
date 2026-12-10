package grpcdb

import (
	"context"
	"fmt"
	"time"

	corepb "github.com/macielcr7/vms-proto-go/gen/database/core"
	idempotencypb "github.com/macielcr7/vms-proto-go/gen/database/idempotency"
	leasepb "github.com/macielcr7/vms-proto-go/gen/database/lease"
	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	grpcmeta "github.com/macielcr7/vms-scheduler/internal/infra/service/shared/grpcmeta"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type DialResult struct {
	Conn   *grpc.ClientConn
	Client *Client
}

func Dial(ctx context.Context, addr string, dialTimeout time.Duration) (DialResult, error) {
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()

	conn, err := grpc.DialContext(
		dialCtx,
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithUnaryInterceptor(grpcmeta.UnaryClientCorrelationInterceptor(appshared.CorrelationIDFromContext)),
	)
	if err != nil {
		return DialResult{}, fmt.Errorf("dial vms-database: %w", err)
	}

	return DialResult{
		Conn: conn,
		Client: &Client{
			Core:        corepb.NewVmsDatabaseCoreServiceClient(conn),
			Idempotency: idempotencypb.NewVmsDatabaseIdempotencyServiceClient(conn),
			Lease:       leasepb.NewVmsDatabaseLeaseServiceClient(conn),
			Media:       mediapb.NewVmsDatabaseMediaServiceClient(conn),
			System:      systempb.NewVmsDatabaseSystemServiceClient(conn),
		},
	}, nil
}
