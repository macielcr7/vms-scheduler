package shared

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	conversioncandidate "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/conversion_candidate"
	schedulerrepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/scheduler"
)

const (
	defaultMediaJobTimeout         = 30 * time.Second
	mediaListTimeout               = 5 * time.Second
	defaultMediaItemTimeout        = 10 * time.Second
	mediaWorkers                   = 4
	maxMediaPageSize        uint32 = 500
	maxMediaErrors                 = 10
)

// MediaJobContext applies a fallback deadline for callers outside cron.
func MediaJobContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, defaultMediaJobTimeout)
}

// WalkMediaPages processes recordings and replays fairly within one job deadline.
// Its worker ceiling bounds concurrency against the configured storage backend.
func WalkMediaPages[T, R any](
	ctx context.Context,
	limit uint32,
	itemTimeout time.Duration,
	list func(context.Context, string, schedulerrepo.MediaMaintenanceCursor, uint32) (schedulerrepo.MediaMaintenancePage[T], error),
	cursor func(T) schedulerrepo.MediaMaintenanceCursor,
	handle func(context.Context, T) (R, error),
	collect func(R),
) (oldestBacklogAgeSeconds uint64, backlogObserved bool, err error) {
	if itemTimeout <= 0 {
		itemTimeout = defaultMediaItemTimeout
	}
	if limit == 0 {
		limit = 100
	}
	limit = min(limit, maxMediaPageSize)

	type stream struct {
		kind            string
		after           schedulerrepo.MediaMaintenanceCursor
		exhausted       bool
		backlogObserved bool
		items           []T
	}
	streams := [2]stream{{kind: conversioncandidate.MediaTypeRecording}, {kind: conversioncandidate.MediaTypeReplay}}
	var reported []error
	addError := func(err error) {
		if err != nil && len(reported) < maxMediaErrors {
			reported = append(reported, err)
		}
	}

	for next := 0; ctx.Err() == nil && (!streams[0].exhausted || !streams[1].exhausted); next = 1 - next {
		for offset := range streams {
			index := (next + offset) % len(streams)
			current := &streams[index]
			current.items = nil
			if current.exhausted || ctx.Err() != nil {
				continue
			}
			pageSize := limit
			if !streams[1-index].exhausted {
				pageSize = (limit + 1 - uint32(offset)) / 2
			} else if offset > 0 && len(streams[1-index].items) > 0 {
				pageSize -= uint32(len(streams[1-index].items))
			}
			if pageSize == 0 {
				continue
			}

			listCtx, cancel := context.WithTimeout(ctx, mediaListTimeout)
			page, err := list(listCtx, current.kind, current.after, pageSize)
			cancel()
			if err != nil {
				addError(fmt.Errorf("list %s after %+v: %w", current.kind, current.after, err))
				current.exhausted = true
				continue
			}
			if current.after.MediaID == 0 {
				current.backlogObserved = true
				oldestBacklogAgeSeconds = max(oldestBacklogAgeSeconds, page.OldestBacklogAgeSeconds)
			}
			items := page.Items
			if len(items) > 0 {
				last := cursor(items[len(items)-1])
				if last.ReadyAtUnixSeconds < current.after.ReadyAtUnixSeconds ||
					(last.ReadyAtUnixSeconds == current.after.ReadyAtUnixSeconds && last.MediaID <= current.after.MediaID) {
					addError(fmt.Errorf("invalid %s page after %+v", current.kind, current.after))
					current.exhausted = true
					continue
				}
				current.after = last
			}
			current.items = items
			current.exhausted = len(items) < int(pageSize)
		}

		page := make([]T, 0, len(streams[0].items)+len(streams[1].items))
		for i := 0; i < max(len(streams[0].items), len(streams[1].items)); i++ {
			for offset := range streams {
				if items := streams[(next+offset)%len(streams)].items; i < len(items) {
					page = append(page, items[i])
				}
			}
		}
		runMediaPage(ctx, page, itemTimeout, handle, func(value R, err error) {
			collect(value)
			addError(err)
		})
	}
	return oldestBacklogAgeSeconds, streams[0].backlogObserved && streams[1].backlogObserved, errors.Join(errors.Join(reported...), ctx.Err())
}

func runMediaPage[T, R any](ctx context.Context, items []T, itemTimeout time.Duration, handle func(context.Context, T) (R, error), collect func(R, error)) {
	type result struct {
		value   R
		err     error
		handled bool
	}
	results := make([]result, len(items))
	var next atomic.Uint32
	var workers sync.WaitGroup
	for range min(mediaWorkers, len(items)) {
		workers.Go(func() {
			for ctx.Err() == nil {
				index := int(next.Add(1) - 1)
				if index >= len(items) {
					return
				}
				itemCtx, cancel := context.WithTimeout(ctx, itemTimeout)
				value, err := handle(itemCtx, items[index])
				cancel()
				results[index] = result{value: value, err: err, handled: true}
			}
		})
	}
	workers.Wait()
	for _, result := range results {
		if result.handled {
			collect(result.value, result.err)
		}
	}
}
