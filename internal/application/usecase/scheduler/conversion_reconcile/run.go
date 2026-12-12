package conversion_reconcile

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

const (
	sourceService            = "vms-scheduler"
	keyAutoConversionEnabled = "media.auto_conversion_enabled"
)

var ErrInvalidInput = errors.New("invalid input")

type RunInput struct{}

type RunOutput struct {
	BacklogObserved         bool
	OldestBacklogAgeSeconds uint64
	Scanned                 int
	Published               int
	Skipped                 int
	Failed                  int
}

type RunConversionReconcile struct {
	Media       schedulerrepo.ConversionReconcileRepository
	System      systemrepo.ConfigRepository
	FileStore   schedulersvc.FileStore
	Publisher   schedulersvc.Publisher
	Alerts      systemrepo.AlertRepository
	ItemTimeout time.Duration
	BatchLimit  uint32
}

func (u RunConversionReconcile) Execute(ctx context.Context, _ RunInput) (RunOutput, error) {
	if u.Media == nil || u.System == nil || u.FileStore == nil || u.Publisher == nil {
		return RunOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}

	ctx, cancel := appshared.MediaJobContext(ctx)
	defer cancel()
	rctx := baseRequestContext(ctx)
	autoEnabled, err := u.readAutoConversionEnabled(ctx, rctx)
	if err != nil {
		return RunOutput{}, err
	}

	var output RunOutput
	output.OldestBacklogAgeSeconds, output.BacklogObserved, err = appshared.WalkMediaPages(ctx, u.BatchLimit, u.ItemTimeout,
		func(ctx context.Context, kind string, after schedulerrepo.MediaMaintenanceCursor, limit uint32) (schedulerrepo.MediaMaintenancePage[schedulerrepo.ConversionReconcileCandidate], error) {
			return u.Media.ListConversionReconcileCandidates(ctx, rctx, kind, autoEnabled, after.MediaID, limit)
		},
		func(candidate schedulerrepo.ConversionReconcileCandidate) schedulerrepo.MediaMaintenanceCursor {
			return schedulerrepo.MediaMaintenanceCursor{MediaID: candidate.Job.MediaID}
		},
		u.handleCandidate,
		func(item RunOutput) {
			output.Scanned++
			output.Published += item.Published
			output.Skipped += item.Skipped
			output.Failed += item.Failed
		},
	)
	return output, err
}

func (u RunConversionReconcile) handleCandidate(ctx context.Context, candidate schedulerrepo.ConversionReconcileCandidate) (RunOutput, error) {
	job := candidate.Job
	cleanupOnly := job.ConversionStatus == "completed"
	available := true
	var operation string
	var probeErr error
	if !cleanupOnly {
		probeBudget := 4 * time.Second
		if deadline, ok := ctx.Deadline(); ok {
			probeBudget = min(probeBudget, time.Until(deadline)/2)
		}
		probeCtx, cancel := context.WithTimeout(ctx, probeBudget)
		available, operation, probeErr = u.findStorageMedia(probeCtx, job)
		cancel()
	}

	// Probing storage is read-only. The compare-and-set validates the observed
	// state and claim before publishing, or persists backoff for another probe.
	if err := ctx.Err(); err != nil {
		return RunOutput{Failed: 1}, err
	}
	generation, applied, err := u.Media.PrepareConversionReconcile(ctx, baseRequestContext(ctx), candidate, available)
	if probeErr != nil {
		u.emitStorageWarning(ctx, job, operation, probeErr)
		return RunOutput{Failed: 1}, fmt.Errorf("%s:%d: %w", job.MediaType, job.MediaID, errors.Join(probeErr, err))
	}
	if err != nil {
		return RunOutput{Failed: 1}, fmt.Errorf("%s:%d: reserve conversion: %w", job.MediaType, job.MediaID, err)
	}
	if !applied {
		return RunOutput{Skipped: 1}, nil
	}
	if !available {
		reason := "source and target files are missing during conversion reconcile"
		if job.SourceFilePath == "" {
			reason = "source file path is missing during conversion reconcile"
		}
		u.emitMediaMissing(ctx, job, reason)
		return RunOutput{Skipped: 1}, nil
	}
	if err := ctx.Err(); err != nil {
		return RunOutput{Failed: 1}, err
	}

	if !cleanupOnly {
		job.ConversionStatus = "queued"
	}
	job.ConversionGeneration = generation
	if err := u.Publisher.PublishConversion(ctx, job); err != nil {
		return RunOutput{Failed: 1}, fmt.Errorf("%s:%d: publish conversion: %w", job.MediaType, job.MediaID, err)
	}
	return RunOutput{Published: 1}, nil
}

func (u RunConversionReconcile) findStorageMedia(ctx context.Context, candidate conversioncandidate.Candidate) (bool, string, error) {
	if candidate.SourceFilePath == "" {
		return false, "", nil
	}
	if err := ctx.Err(); err != nil {
		return false, "source_exists", err
	}
	sourceExists, err := u.FileStore.Exists(ctx, candidate.SourceFilePath)
	if err != nil || sourceExists || candidate.TargetFilePath == "" {
		return sourceExists && err == nil, "source_exists", err
	}
	if err := ctx.Err(); err != nil {
		return false, "target_exists", err
	}
	targetExists, err := u.FileStore.Exists(ctx, candidate.TargetFilePath)
	return targetExists && err == nil, "target_exists", err
}

func (u RunConversionReconcile) readAutoConversionEnabled(ctx context.Context, rctx requestcontext.RequestContext) (bool, error) {
	value, err := u.System.GetValue(ctx, rctx, keyAutoConversionEnabled)
	switch {
	case err == nil:
	case errors.Is(err, repositorycommon.ErrNotFound):
		return true, nil
	default:
		return false, err
	}

	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "true", "1", "yes", "on":
		return true, nil
	case "false", "0", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("invalid %s: %q", keyAutoConversionEnabled, value)
	}
}

func baseRequestContext(ctx context.Context) requestcontext.RequestContext {
	return requestcontext.RequestContext{
		CorrelationID: appshared.CorrelationIDFromContext(ctx),
		SourceService: sourceService,
	}
}

func (u RunConversionReconcile) emitMediaMissing(ctx context.Context, candidate conversioncandidate.Candidate, reason string) {
	if u.Alerts == nil {
		return
	}
	_ = u.Alerts.Upsert(ctx, baseRequestContext(ctx), systemrepo.UpsertAlertInput{
		AlertType:    "MEDIA_MISSING",
		Severity:     systemrepo.AlertSeverityMedium,
		Title:        "Media missing",
		Message:      fmt.Sprintf("media %s %d is missing: %s", resourceTypeFromCandidate(candidate.MediaType), candidate.MediaID, strings.TrimSpace(reason)),
		Source:       sourceService,
		ResourceType: resourceTypeFromCandidate(candidate.MediaType),
		ResourceID:   candidate.MediaID,
	})
}

func (u RunConversionReconcile) emitStorageWarning(ctx context.Context, candidate conversioncandidate.Candidate, operation string, err error) {
	if u.Alerts == nil || err == nil {
		return
	}
	_ = u.Alerts.Upsert(ctx, baseRequestContext(ctx), systemrepo.UpsertAlertInput{
		AlertType:    "STORAGE_WARNING",
		Severity:     systemrepo.AlertSeverityHigh,
		Title:        "Storage warning",
		Message:      fmt.Sprintf("storage operation %s failed for %s %d: %s", strings.TrimSpace(operation), resourceTypeFromCandidate(candidate.MediaType), candidate.MediaID, strings.TrimSpace(err.Error())),
		Source:       sourceService,
		ResourceType: resourceTypeFromCandidate(candidate.MediaType),
		ResourceID:   candidate.MediaID,
	})
}

func resourceTypeFromCandidate(mediaType string) string {
	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case "recording":
		return "recording"
	case "replay":
		return "replay"
	default:
		return strings.ToLower(strings.TrimSpace(mediaType))
	}
}
