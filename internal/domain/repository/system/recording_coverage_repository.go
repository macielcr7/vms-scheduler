package system

import (
	"context"
	"errors"

	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
)

// RecordingCoverageReport counts the occurrences checked and the alert transitions committed.
type RecordingCoverageReport struct {
	Checked, Opened, Resolved, Deferred uint32
	RecoveryRequested, RecoveryDeferred uint32
}

// RecordingCoverageRecoveryOptions bounds optional recovery of recording gaps.
// A zero limit disables recovery.
type RecordingCoverageRecoveryOptions struct {
	Limit      uint32
	MaxSeconds uint32
	CameraIDs  []uint64
}

// Validate enforces the public recovery limits before options reach the database.
func (o RecordingCoverageRecoveryOptions) Validate() error {
	if o.Limit > 16 {
		return errors.New("limit must be between 0 and 16")
	}
	if o.MaxSeconds > 3600 || (o.Limit > 0 && o.MaxSeconds == 0) {
		return errors.New("maximum seconds must be between 1 and 3600 when recovery is enabled")
	}
	if len(o.CameraIDs) > 256 {
		return errors.New("camera ID filter must contain at most 256 distinct IDs")
	}
	seen := make(map[uint64]struct{}, len(o.CameraIDs))
	for _, id := range o.CameraIDs {
		if id == 0 {
			return errors.New("camera ID filter must contain only positive IDs")
		}
		if _, exists := seen[id]; exists {
			return errors.New("camera ID filter must contain distinct IDs")
		}
		seen[id] = struct{}{}
	}
	return nil
}

// RecordingCoverageRepository reconciles coverage alerts and may request bounded recovery.
type RecordingCoverageRepository interface {
	ReconcileRecordingCoverage(ctx context.Context, rctx requestcontext.RequestContext, limit, graceSeconds uint32, recovery RecordingCoverageRecoveryOptions) (RecordingCoverageReport, error)
}
