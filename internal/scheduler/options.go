package scheduler

import (
	"slices"

	"time"

	"github.com/zsweiter/hydra/domain"

	"github.com/zsweiter/hydra/pkg/logger"
)

// SetMaxAttempts sets the retry budget of generated jobs.
// Must be called before Run.
func (s *Scheduler) SetMaxAttempts(n int) {
	s.maxAttempts = n
}

// SetLogger sets where the scheduler logs: storage errors,
// stalled and recovered deliveries, and rules that no longer
// compile. Must be called before Run.
func (s *Scheduler) SetLogger(log logger.Logger) {
	if log != nil {
		s.log = log.With(logger.Fields{"component": "scheduler"})
	}
}

// SetDirect sets how the jobs of each queue are delivered
// directly (nil for none, the default: jobs are stored). Must
// be called before Run.
func (s *Scheduler) SetDirect(lookup func(domain.QueueName) DirectFunc) {
	if lookup != nil {
		s.direct = lookup
	}
}

// SetOutbox sets what happens to occurrences a DirectFunc
// fails to deliver. With the outbox (the default) they are
// claimed with their jobs stored, and the job queue retries
// them. Without it nothing but the schedules is stored: the
// occurrence is not claimed, its schedule does not advance,
// and the same jobs are delivered again with exponential
// backoff until they all succeed. Must be called before Run.
func (s *Scheduler) SetOutbox(enabled bool) {
	s.outbox = enabled
}

// SetCatchUpBatch caps the occurrences a catch-up schedule
// generates per claim. A schedule further behind keeps its
// place in the backlog and continues on its next slice, in
// order, so a long downtime never turns into one huge write.
// Must be called before Run.
func (s *Scheduler) SetCatchUpBatch(n int) {
	if n > 0 {
		s.catchUpBatch = n
	}
}

// SetWindow sets how far ahead schedules are loaded into
// memory, and how many at most per load. Must be called
// before Load.
func (s *Scheduler) SetWindow(window time.Duration, limit int) {
	if window > 0 {
		s.window = window
	}
	if limit > 0 {
		s.windowLimit = limit
	}
}

// SetFireBatch sets how many due schedules fire together, and
// over how many concurrent storage round trips their claims
// are split. Must be called before Run.
func (s *Scheduler) SetFireBatch(size, concurrency int) {
	if size > 0 {
		s.fireBatch = size
	}
	if concurrency > 0 {
		s.concurrency = concurrency
	}
}

// SetDrainTimeout sets how long a batch being fired when Run's
// context ends may still take to be delivered and claimed
// (default DefaultDrainTimeout). Zero abandons it at once: its
// occurrences are fired again, by this instance on restart or
// by another. Must be called before Run.
func (s *Scheduler) SetDrainTimeout(d time.Duration) {
	if d >= 0 {
		s.drainTimeout = d
	}
}

// SetPayloadCacheBudget sets the data budget, in bytes, of the
// strong part of the payload cache (default
// payloadStrongBytes). Zero or less keeps the default. Must be
// called before Run.
func (s *Scheduler) SetPayloadCacheBudget(n int) {
	if n > 0 {
		s.payloads.budgetBytes = n
	}
}

// SetShards restricts the scheduler to the schedules of the
// given shards (nil for all) and reloads its window if they
// changed, which it reports. Instances sharing a storage split
// the shards between them.
//
// The new view is built first and swapped in atomically
// (copy-on-write): readers of the shards — window loads,
// ownership checks, stats — never take a lock.
func (s *Scheduler) SetShards(shards []int) bool {
	view := new(shardView)
	if shards != nil {
		// A copy: the caller owns its slice.
		view.shards = slices.Clone(shards)
		set := new([domain.ShardCount]bool)
		for _, sh := range shards {
			set[sh] = true
		}
		view.set = set
	}

	old := s.shard.Swap(view)
	if !sameOwnership(old, view) {
		select {
		case s.reloadChan <- struct{}{}:
		default:
		}
		return true
	}
	return false
}

// sameOwnership reports whether two views own the same shards:
// a view without an explicit set (nil, as after New) and one
// built from SetShards(nil) both own every shard.
func sameOwnership(a, b *shardView) bool {
	aExplicit, bExplicit := a != nil && a.set != nil, b != nil && b.set != nil
	if aExplicit != bExplicit {
		return false
	}

	if !aExplicit {
		return true
	}

	return *a.set == *b.set
}
