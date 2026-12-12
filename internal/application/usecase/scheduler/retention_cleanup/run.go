package retention_cleanup

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"

	appshared "github.com/macielcr7/vms-scheduler/internal/application/service/shared"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	cleanupcandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/cleanup_candidate"
	repositorycommon "github.com/macielcr7/vms-scheduler/internal/domain/repository/common"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
	systemrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/system"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
)

const (
	sourceService        = "vms-scheduler"
	keyRetentionDays     = "recording.retention_days"
	keyAutoCleanup       = "recording.auto_cleanup"
	defaultRetentionDays = 30
	// Every storage operation must finish inside the 60-second Database lease.
	maxRetentionItemTimeout = 45 * time.Second
)

var ErrInvalidInput = errors.New("invalid input")

type RunInput struct{}

type RunOutput struct {
	BacklogObserved         bool
	AutoCleanup             bool
	OldestBacklogAgeSeconds uint64
	Scanned                 int
	Deleted                 int
	Warnings                int
	Failed                  int
}

type RunRetentionCleanup struct {
	System      systemrepo.ConfigRepository
	Media       schedulerrepo.RetentionRepository
	Alerts      systemrepo.AlertRepository
	FileStore   schedulersvc.FileStore
	ItemTimeout time.Duration
	BatchLimit  uint32
}

func (u RunRetentionCleanup) Execute(ctx context.Context, _ RunInput) (RunOutput, error) {
	if u.System == nil || u.Media == nil || u.FileStore == nil {
		return RunOutput{}, fmt.Errorf("%w: dependencies are required", ErrInvalidInput)
	}
	ctx, cancel := appshared.MediaJobContext(ctx)
	defer cancel()
	rctx := baseRequestContext(ctx)
	autoCleanup, err := u.readAutoCleanup(ctx, rctx)
	if err != nil || !autoCleanup {
		return RunOutput{}, err
	}
	retentionDays, err := u.readRetentionDays(ctx, rctx)
	if err != nil {
		return RunOutput{}, err
	}

	output := RunOutput{AutoCleanup: true}
	output.OldestBacklogAgeSeconds, output.BacklogObserved, err = appshared.WalkMediaPages(ctx, u.BatchLimit, min(u.ItemTimeout, maxRetentionItemTimeout),
		func(ctx context.Context, kind string, after schedulerrepo.MediaMaintenanceCursor, limit uint32) (schedulerrepo.MediaMaintenancePage[schedulerrepo.RetentionCandidate], error) {
			return u.Media.ListRetentionCandidates(ctx, rctx, kind, retentionDays, after, limit)
		},
		func(candidate schedulerrepo.RetentionCandidate) schedulerrepo.MediaMaintenanceCursor {
			return schedulerrepo.MediaMaintenanceCursor{MediaID: candidate.MediaID, ReadyAtUnixSeconds: candidate.ReadyAtUnixSeconds}
		},
		func(ctx context.Context, candidate schedulerrepo.RetentionCandidate) (RunOutput, error) {
			output, err := u.handleCandidate(ctx, candidate, retentionDays)
			if err != nil {
				err = fmt.Errorf("%s:%d: %w", candidate.MediaType, candidate.MediaID, err)
			}
			return output, err
		},
		func(item RunOutput) {
			output.Scanned++
			output.Deleted += item.Deleted
			output.Warnings += item.Warnings
			output.Failed += item.Failed
		},
	)
	return output, err
}

func (u RunRetentionCleanup) handleCandidate(ctx context.Context, candidate schedulerrepo.RetentionCandidate, defaultRetentionDays uint32) (RunOutput, error) {
	rctx := baseRequestContext(ctx)
	reservation, err := u.Media.ReserveRetention(ctx, rctx, candidate, defaultRetentionDays)
	if err != nil {
		return RunOutput{Failed: 1}, fmt.Errorf("reserve retention: %w", err)
	}
	if reservation.Attempt == 0 {
		return RunOutput{}, nil
	}

	media := reservation.Media
	// The reservation fences conversion state and retains the observed
	// generation. Clean a bounded set of superseded outputs before removing
	// the recorded winner and original through the ordinary retention flow.
	for _, orphan := range supersededGenerationPaths(candidate, media) {
		exists, err := existsIfPresent(ctx, u.FileStore, orphan)
		if err != nil {
			u.emitStorageWarning(ctx, media, "orphan_exists", err)
			return RunOutput{Failed: 1}, err
		}
		if exists {
			if err := u.deleteFile(ctx, media, orphan, "delete_orphan"); err != nil {
				return RunOutput{Failed: 1}, err
			}
		}
	}
	originalExists, err := existsIfPresent(ctx, u.FileStore, media.OriginalFilePath)
	if err != nil {
		u.emitStorageWarning(ctx, media, "original_exists", err)
		return RunOutput{Failed: 1}, err
	}
	mp4Exists, err := existsIfPresent(ctx, u.FileStore, media.Mp4FilePath)
	if err != nil {
		u.emitStorageWarning(ctx, media, "mp4_exists", err)
		return RunOutput{Failed: 1}, err
	}

	if mp4Exists {
		if err := u.deleteFile(ctx, media, media.Mp4FilePath, "delete_mp4"); err != nil {
			return RunOutput{Failed: 1}, err
		}
	}
	if originalExists {
		if err := u.deleteFile(ctx, media, media.OriginalFilePath, "delete_original"); err != nil {
			return RunOutput{Failed: 1}, err
		}
	}

	output := RunOutput{}
	// When resuming, absent objects may have been deleted by the prior owner.
	if reservation.Attempt == 1 && !originalExists && !mp4Exists {
		output.Warnings = 1
		u.emitMediaMissing(ctx, media, "original and converted files are missing during retention cleanup")
	}

	if err := ctx.Err(); err != nil {
		output.Failed = 1
		return output, err
	}
	deleted, err := u.Media.FinishRetention(ctx, rctx, reservation)
	if err != nil {
		output.Failed = 1
		return output, err
	}
	if !deleted {
		output.Failed = 1
		return output, fmt.Errorf("retention reservation was lost before finalization: %w", repositorycommon.ErrConflict)
	}
	output.Deleted = 1
	return output, nil
}

// supersededGenerationPaths only recognizes a winner whose generation and
// filename follow from the reserved row and its original. Legacy or malformed
// paths are left to the existing retention logic without guessing ownership.
func supersededGenerationPaths(candidate schedulerrepo.RetentionCandidate, media cleanupcandidate.Candidate) []string {
	if candidate.ConversionStatus != "completed" || candidate.ConversionGeneration < 2 ||
		media.MediaType != candidate.MediaType || media.MediaID != candidate.MediaID {
		return nil
	}
	original, winner := media.OriginalFilePath, media.Mp4FilePath
	if original == "" || winner == "" || strings.ContainsAny(original, "\\\x00") ||
		strings.ContainsAny(winner, "\\\x00") || path.IsAbs(original) || path.IsAbs(winner) ||
		path.Clean(original) != original || path.Clean(winner) != winner ||
		original == ".." || strings.HasPrefix(original, "../") ||
		winner == ".." || strings.HasPrefix(winner, "../") {
		return nil
	}
	ext := path.Ext(original)
	if !strings.EqualFold(ext, ".dav") {
		return nil
	}
	name := strings.TrimSuffix(path.Base(original), ext) + ".mp4"
	root := path.Join(path.Dir(original), ".conversion")
	if winner != path.Join(root, strconv.FormatUint(candidate.ConversionGeneration, 10), name) {
		return nil
	}
	paths := make([]string, 0, 2)
	for offset := uint64(1); offset <= 2 && offset < candidate.ConversionGeneration; offset++ {
		paths = append(paths, path.Join(root, strconv.FormatUint(candidate.ConversionGeneration-offset, 10), name))
	}
	return paths
}

func (u RunRetentionCleanup) deleteFile(ctx context.Context, candidate cleanupcandidate.Candidate, path string, operation string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := u.FileStore.Delete(ctx, path); err != nil {
		u.emitStorageWarning(ctx, candidate, operation, err)
		return err
	}
	return nil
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

func (u RunRetentionCleanup) readRetentionDays(ctx context.Context, rctx requestcontext.RequestContext) (uint32, error) {
	value, err := u.System.GetValue(ctx, rctx, keyRetentionDays)
	if err != nil {
		return 0, err
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return defaultRetentionDays, nil
	}

	days, err := strconv.ParseUint(value, 10, 32)
	if err != nil || days == 0 {
		return 0, fmt.Errorf("invalid %s: %q", keyRetentionDays, value)
	}
	return uint32(days), nil
}

func existsIfPresent(ctx context.Context, store schedulersvc.FileStore, relativePath string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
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
