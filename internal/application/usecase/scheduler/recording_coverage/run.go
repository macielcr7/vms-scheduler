package recording_coverage

import (
	"context"
	"errors"
	"fmt"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

// RunRecordingCoverage checks one bounded batch per scheduler tick.
type RunRecordingCoverage struct {
	Coverage               systemrepo.RecordingCoverageRepository
	BatchLimit             uint32
	GraceSeconds           uint32
	AutoRecoveryLimit      uint32
	AutoRecoveryMaxSeconds uint32
	AutoRecoveryCameraIDs  []uint64
}

// Execute passes the leader's execution deadline and correlation ID to the database.
func (u RunRecordingCoverage) Execute(ctx context.Context) (systemrepo.RecordingCoverageReport, error) {
	if err := ctx.Err(); err != nil {
		return systemrepo.RecordingCoverageReport{}, err
	}
	if u.Coverage == nil || u.GraceSeconds < 30 || u.GraceSeconds > 3600 {
		return systemrepo.RecordingCoverageReport{}, errors.New("invalid recording coverage configuration")
	}
	recovery, err := autoRecoveryOptions(u)
	if err != nil {
		return systemrepo.RecordingCoverageReport{}, err
	}
	rctx := requestcontext.RequestContext{
		CorrelationID: appshared.CorrelationIDFromContext(ctx),
		SourceService: "vms-scheduler",
	}
	limit := min(100, schedulersvc.NormalizeBatchLimit(u.BatchLimit))
	return u.Coverage.ReconcileRecordingCoverage(ctx, rctx, limit, u.GraceSeconds, recovery)
}

func autoRecoveryOptions(u RunRecordingCoverage) (systemrepo.RecordingCoverageRecoveryOptions, error) {
	recovery := systemrepo.RecordingCoverageRecoveryOptions{
		Limit: u.AutoRecoveryLimit, MaxSeconds: u.AutoRecoveryMaxSeconds, CameraIDs: u.AutoRecoveryCameraIDs,
	}
	if err := recovery.Validate(); err != nil {
		return systemrepo.RecordingCoverageRecoveryOptions{}, fmt.Errorf("invalid recording auto recovery configuration: %w", err)
	}
	if recovery.Limit == 0 {
		return systemrepo.RecordingCoverageRecoveryOptions{}, nil
	}
	recovery.CameraIDs = append([]uint64(nil), recovery.CameraIDs...)
	return recovery, nil
}
