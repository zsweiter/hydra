package scheduler

import (
	"github.com/zsweiter/hydra/domain"
	"time"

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

// SetShards restricts the scheduler to the schedules of the
// given shards (nil for all) and reloads its window if they
// changed, which it reports. Instances sharing a storage split
// the shards between them.
func (s *Scheduler) SetShards(shards []int) bool {
	var set *[domain.ShardCount]bool
	if shards != nil {
		set = new([domain.ShardCount]bool)
		for _, sh := range shards {
			set[sh] = true
		}
	}

	s.mu.Lock()
	changed := s.shardSet != set && (s.shardSet == nil || set == nil || *s.shardSet != *set)
	s.shards = shards
	s.shardSet = set
	s.mu.Unlock()

	if changed {
		select {
		case s.reloadChan <- struct{}{}:
		default:
		}
	}
	return changed
}
