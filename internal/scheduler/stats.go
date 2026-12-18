package scheduler

import (
	"sync/atomic"

	"github.com/zsweiter/hydra/domain"

	"github.com/zsweiter/hydra/pkg/logger"
)

// counters are cumulative figures of the scheduler.
type counters struct {
	claimed   atomic.Int64
	lost      atomic.Int64
	delivered atomic.Int64
	outboxed  atomic.Int64
	retried   atomic.Int64
	stalled   atomic.Int64 // a gauge: schedules failing for stallAfter attempts

	storeErrors atomic.Int64
	rezoned     atomic.Int64
}

// storeError counts and logs a failed storage operation.
func (s *Scheduler) storeError(op string, err error, fields ...logger.Fields) {
	s.stats.storeErrors.Add(1)
	s.log.Error(err, append([]logger.Fields{{"op": op}}, fields...)...)
}

// Stats is a point-in-time view of the scheduler.
type Stats struct {
	Loaded  int // schedules held in memory, backlog and those firing included
	Backlog int // catch-up schedules still behind
	Shards  int // shards owned

	// Cumulative counts: occurrences claimed, claims lost to
	// another instance, occurrences delivered directly, and
	// occurrences stored as jobs after a direct delivery failed.
	Claimed   int64
	Lost      int64
	Delivered int64
	Outboxed  int64

	// Without the outbox: deliveries retried, and schedules
	// whose delivery has failed stallAfter times in a row.
	Retried int64
	Stalled int64

	// StoreErrors counts failed storage operations (loads,
	// syncs, claims); each is retried.
	StoreErrors int64

	// Rezoned counts schedules whose stored NextRunAt was no
	// longer an occurrence of their rule in its zone, and fired
	// at the one replacing it (see rule.Rezone).
	Rezoned int64
}

// Stats returns the current scheduler figures. Safe to call
// from any goroutine.
func (s *Scheduler) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	shards := domain.ShardCount
	if view := s.shard.Load(); view != nil && view.shards != nil {
		shards = len(view.shards)
	}

	return Stats{
		Loaded:    len(s.entries) + len(s.firing),
		Backlog:   s.backlog.Len(),
		Shards:    shards,
		Claimed:   s.stats.claimed.Load(),
		Lost:      s.stats.lost.Load(),
		Delivered: s.stats.delivered.Load(),
		Outboxed:  s.stats.outboxed.Load(),
		Retried:   s.stats.retried.Load(),
		Stalled:   s.stats.stalled.Load(),

		StoreErrors: s.stats.storeErrors.Load(),
		Rezoned:     s.stats.rezoned.Load(),
	}
}
