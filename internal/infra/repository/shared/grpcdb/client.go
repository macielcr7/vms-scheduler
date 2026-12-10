package grpcdb

import (
	corepb "github.com/macielcr7/vms-proto-go/gen/database/core"
	idempotencypb "github.com/macielcr7/vms-proto-go/gen/database/idempotency"
	leasepb "github.com/macielcr7/vms-proto-go/gen/database/lease"
	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
)

type Client struct {
	Core        corepb.VmsDatabaseCoreServiceClient
	Idempotency idempotencypb.VmsDatabaseIdempotencyServiceClient
	Lease       leasepb.VmsDatabaseLeaseServiceClient
	Media       mediapb.VmsDatabaseMediaServiceClient
	System      systempb.VmsDatabaseSystemServiceClient
}
