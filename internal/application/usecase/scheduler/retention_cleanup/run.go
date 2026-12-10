package retention_cleanup

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

const (
	sourceService        = "vms-scheduler"
	keyRetentionDays     = "recording.retention_days"
	keyAutoCleanup       = "recording.auto_cleanup"
	defaultRetentionDays = 30
)

var ErrInvalidInput = errors.New("invalid input")

type RunInput struct {
	Now time.Time
}

type RunOutput struct {
	AutoCleanup bool
	Scanned     int
	Deleted     int
	Warnings    int
	Failed      int
}

type RunRetentionCleanup struct {
	System     systemrepo.ConfigRepository
	Media      schedulerrepo.MediaRepository
	Alerts     systemrepo.AlertRepository
	FileStore  schedulersvc.FileStore
	Clock      appshared.Clock
	BatchLimit uint32
}

func (u RunRetentionCleanup) Execute(ctx context.Context, input RunInput) (RunOutput, error) {
	if u.System == nil || u.Media == nil || u.FileStore == nil {
		return RunOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}

	now := input.Now.UTC()
	if now.IsZero() {
		now = useClock(u.Clock).Now().UTC()
	}

	rctx := baseRequestContext(ctx)
	autoCleanup, err := u.readAutoCleanup(ctx, rctx)
	if err != nil {
		return RunOutput{}, err
	}
	if !autoCleanup {
		return RunOutput{AutoCleanup: false}, nil
	}

	retentionDays, err := u.readRetentionDays(ctx, rctx)
	if err != nil {
		return RunOutput{}, err
	}

	items, err := u.Media.ListExpired(ctx, rctx, now, uint32(retentionDays), normalizeLimit(u.BatchLimit))
	if err != nil {
		return RunOutput{}, err
	}

	output := RunOutput{
		AutoCleanup: true,
		Scanned:     len(items),
	}
	var itemErrors []error
	for _, item := range items {
		itemOutput, itemErr := u.handleCandidate(ctx, item.Normalize())
		output.Deleted += itemOutput.Deleted
		output.Warnings += itemOutput.Warnings
		output.Failed += itemOutput.Failed
		if itemErr != nil {
			itemErrors = append(itemErrors, fmt.Errorf("%s:%d: %w", item.MediaType, item.MediaID, itemErr))
		}
	}

	return output, errors.Join(itemErrors...)
}

func (u RunRetentionCleanup) handleCandidate(ctx context.Context, candidate cleanupcandidate.Candidate) (RunOutput, error) {
	originalExists, err := existsIfPresent(ctx, u.FileStore, candidate.OriginalFilePath)
	if err != nil {
		u.emitStorageWarning(ctx, candidate, "original_exists", err)
		return RunOutput{Failed: 1}, err
	}
	mp4Exists, err := existsIfPresent(ctx, u.FileStore, candidate.Mp4FilePath)
	if err != nil {
		u.emitStorageWarning(ctx, candidate, "mp4_exists", err)
		return RunOutput{Failed: 1}, err
	}

	if mp4Exists {
		if err := u.FileStore.Delete(ctx, candidate.Mp4FilePath); err != nil {
			u.emitStorageWarning(ctx, candidate, "delete_mp4", err)
			return RunOutput{Failed: 1}, err
		}
	}
	if originalExists {
		if err := u.FileStore.Delete(ctx, candidate.OriginalFilePath); err != nil {
			u.emitStorageWarning(ctx, candidate, "delete_original", err)
			return RunOutput{Failed: 1}, err
		}
	}

	output := RunOutput{}
	if !originalExists && !mp4Exists {
		output.Warnings = 1
		u.emitMediaMissing(ctx, candidate, "original and converted files are missing during retention cleanup")
	}

	if err := u.Media.DeleteMedia(ctx, baseRequestContext(ctx), candidate.MediaType, candidate.MediaID); err != nil {
		return RunOutput{Failed: 1}, err
	}
	output.Deleted = 1
	return output, nil
}

func (u RunRetentionCleanup) readAutoCleanup(ctx context.Context, rctx requestcontext.RequestContext) (bool, error) {
	value, err := u.System.GetValue(ctx, rctx, keyAutoCleanup)
	if err != nil {
		return false, err
	}
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "true", "1", "yes", "on":
		return true, nil
	case "false", "0", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("invalid %s: %q", keyAutoCleanup, value)
	}
}

func (u RunRetentionCleanup) readRetentionDays(ctx context.Context, rctx requestcontext.RequestContext) (int, error) {
	value, err := u.System.GetValue(ctx, rctx, keyRetentionDays)
	if err != nil {
		return 0, err
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return defaultRetentionDays, nil
	}

	days, err := strconv.Atoi(value)
	if err != nil || days <= 0 {
		return 0, fmt.Errorf("invalid %s: %q", keyRetentionDays, value)
	}
	return days, nil
}

func existsIfPresent(ctx context.Context, store schedulersvc.FileStore, relativePath string) (bool, error) {
	if strings.TrimSpace(relativePath) == "" {
		return false, nil
	}
	return store.Exists(ctx, relativePath)
}

func baseRequestContext(ctx context.Context) requestcontext.RequestContext {
	return requestcontext.RequestContext{
		CorrelationID: appshared.CorrelationIDFromContext(ctx),
		SourceService: sourceService,
	}
}

func normalizeLimit(limit uint32) uint32 {
	if limit == 0 {
		return 100
	}
	return limit
}

func useClock(clock appshared.Clock) appshared.Clock {
	if clock == nil {
		return appshared.SystemClock{}
	}
	return clock
}

func (u RunRetentionCleanup) emitMediaMissing(ctx context.Context, candidate cleanupcandidate.Candidate, reason string) {
	if u.Alerts == nil {
		return
	}
	_ = u.Alerts.Upsert(ctx, baseRequestContext(ctx), systemrepo.UpsertAlertInput{
		AlertType:    "MEDIA_MISSING",
		Severity:     systemrepo.AlertSeverityMedium,
		Title:        "Media missing",
		Message:      fmt.Sprintf("media %s %d is missing: %s", cleanupResourceType(candidate.MediaType), candidate.MediaID, strings.TrimSpace(reason)),
		Source:       sourceService,
		ResourceType: cleanupResourceType(candidate.MediaType),
		ResourceID:   candidate.MediaID,
	})
}

func (u RunRetentionCleanup) emitStorageWarning(ctx context.Context, candidate cleanupcandidate.Candidate, operation string, err error) {
	if u.Alerts == nil || err == nil {
		return
	}
	_ = u.Alerts.Upsert(ctx, baseRequestContext(ctx), systemrepo.UpsertAlertInput{
		AlertType:    "STORAGE_WARNING",
		Severity:     systemrepo.AlertSeverityHigh,
		Title:        "Storage warning",
		Message:      fmt.Sprintf("storage operation %s failed for %s %d: %s", strings.TrimSpace(operation), cleanupResourceType(candidate.MediaType), candidate.MediaID, strings.TrimSpace(err.Error())),
		Source:       sourceService,
		ResourceType: cleanupResourceType(candidate.MediaType),
		ResourceID:   candidate.MediaID,
	})
}

func cleanupResourceType(mediaType string) string {
	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case "recording":
		return "recording"
	case "replay":
		return "replay"
	default:
		return strings.ToLower(strings.TrimSpace(mediaType))
	}
}
