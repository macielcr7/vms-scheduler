package grpcdb

import (
	"context"
	"errors"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

// ReconcileRecordingCoverage asks the database to check one batch and optionally request bounded recovery.
func (r *Repository) ReconcileRecordingCoverage(ctx context.Context, rctx requestcontext.RequestContext, limit, graceSeconds uint32, recovery systemrepo.RecordingCoverageRecoveryOptions) (systemrepo.RecordingCoverageReport, error) {
	if r.client == nil || r.client.System == nil {
		return systemrepo.RecordingCoverageReport{}, errors.New("system client is required")
	}
	out, err := r.client.System.ReconcileRecordingCoverage(ctx, &systempb.ReconcileRecordingCoverageRequest{
		Context: grpcdbshared.ToCommonRequestContext(rctx), Limit: limit, GraceSeconds: graceSeconds,
		AutoRecoveryLimit: recovery.Limit, AutoRecoveryMaxSeconds: recovery.MaxSeconds,
		AutoRecoveryCameraIds: append([]uint64(nil), recovery.CameraIDs...),
	})
	if err != nil {
		if ctx.Err() != nil {
			return systemrepo.RecordingCoverageReport{}, ctx.Err()
		}
		return systemrepo.RecordingCoverageReport{}, grpcdbshared.MapGRPCError(err)
	}
	return systemrepo.RecordingCoverageReport{
		Checked: out.Checked, Opened: out.Opened, Resolved: out.Resolved, Deferred: out.Deferred,
		RecoveryRequested: out.RecoveryRequested, RecoveryDeferred: out.RecoveryDeferred,
	}, nil
}

var _ systemrepo.RecordingCoverageRepository = (*Repository)(nil)
