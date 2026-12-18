package scheduler

import (
	"container/heap"
	"context"
	"fmt"

	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/rule"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

// push inserts entry into the heap or the backlog, replacing
// any entry of the same schedule so reloads and lost claims
// never duplicate it.
func (s *Scheduler) push(entry *HeapEntry, backlog bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pushLocked(entry, backlog)
}

func (s *Scheduler) pushLocked(entry *HeapEntry, backlog bool) {
	s.removeLocked(entry.ScheduleID)

	entry.inBacklog = backlog
	if backlog {
		heap.Push(s.backlog, entry)
	} else {
		heap.Push(s.heap, entry)
	}

	s.entries[entry.ScheduleID] = entry
}

func (s *Scheduler) removeLocked(scheduleID string) {
	delete(s.firing, scheduleID)
	entry, ok := s.entries[scheduleID]
	if !ok {
		return
	}

	delete(s.entries, scheduleID)
	if entry.inBacklog {
		heap.Remove(s.backlog, entry.Index)
	} else {
		heap.Remove(s.heap, entry.Index)
	}
}

// forget drops a schedule from memory until it is loaded again.
func (s *Scheduler) forget(scheduleID string) {
	s.mu.Lock()
	s.removeLocked(scheduleID)
	s.mu.Unlock()
}

// owns reports whether scheduleID's shard is owned: it reads
// the shard view lock-free, so it may run on any goroutine.
func (s *Scheduler) owns(scheduleID string) bool {
	view := s.shard.Load()
	return view == nil || view.set == nil || view.set[domain.ScheduleShard(scheduleID)]
}

func (s *Scheduler) compile(sch *domain.JobSchedule) (domain.CompiledSchedule, bool) {
	c, err := rule.Compile(sch.Rule)
	if err != nil {
		// A stored rule that no longer parses (e.g. a zone
		// removed from tzdata): the schedule is left alone, and
		// never fires until it is replaced.
		if s.firstBadRule(sch) {
			s.log.Error(fmt.Errorf("schedule %s never fires: its rule does not compile: %w", sch.ID, err), logger.Fields{
				"event": "rule_uncompilable", "schedule": sch.ID, "type": sch.Rule.Type,
				"rule": sch.Rule.Expression, "timezone": sch.Rule.Timezone,
			})
		}
		return nil, false
	}
	return c, true
}

// maxBadRules bounds the revisions remembered by firstBadRule;
// past it they are forgotten and logged again. badRuleKeep is
// how long a revision is remembered: older ones are dropped
// first, so a rule fixed long ago does not crowd the rest.
const (
	maxBadRules = 10_000
	badRuleKeep = 7 * 24 * time.Hour
)

// firstBadRule reports whether the rule of this revision of sch
// failed to compile for the first time.
func (s *Scheduler) firstBadRule(sch *domain.JobSchedule) bool {
	s.badRulesMu.Lock()
	defer s.badRulesMu.Unlock()
	if at, ok := s.badRules[sch.ID]; ok && at.Equal(sch.UpdatedAt) {
		return false
	}

	if s.badRules == nil {
		s.badRules = make(map[string]time.Time)
	}

	if len(s.badRules) >= maxBadRules {
		// Full: forget the revisions that have been bad for
		// longer than badRuleKeep, and only if that frees
		// nothing, start over (they are logged again).
		cutoff := sch.UpdatedAt.Add(-badRuleKeep)
		for id, at := range s.badRules {
			if at.Before(cutoff) {
				delete(s.badRules, id)
			}
		}
		if len(s.badRules) >= maxBadRules {
			s.badRules = make(map[string]time.Time)
		}
	}

	s.badRules[sch.ID] = sch.UpdatedAt
	return true
}

// entryFor builds the entry of a loaded schedule, reusing the
// compiled rule of old while the schedule is unchanged.
func (s *Scheduler) entryFor(sch *domain.JobSchedule, old *HeapEntry) *HeapEntry {
	if sch.ShouldFinish() {
		return nil
	}

	var c domain.CompiledSchedule
	if old != nil && old.compiled != nil && old.UpdatedAt.Equal(sch.UpdatedAt) {
		c = old.compiled
	} else {
		var ok bool
		if c, ok = s.compile(sch); !ok {
			return nil
		}
	}

	e := HeapEntryFromSchedule(sch, c)
	if e != nil && sch.NextRunAt != nil {
		if occ, moved := rule.Rezone(sch.Rule, c, *sch.NextRunAt, sch.LastRunAt); moved {
			e.NextRunNanos, e.rezoned = occ.UnixNano(), true
			s.stats.rezoned.Add(1)
			s.log.Info("schedule moved: its zone's rules changed", logger.Fields{
				"event": "schedule_rezoned", "schedule": sch.ID, "timezone": sch.Rule.Timezone,
				"stored": sch.NextRunAt.UTC().Format(time.RFC3339), "next": occ.UTC().Format(time.RFC3339),
			})
		}
	}

	return e
}

// shardFilter returns the owned shards for a window load, or
// nil for every shard. The view is immutable, so the slice is
// safe to hand out.
func (s *Scheduler) shardFilter() []int {
	view := s.shard.Load()
	if view == nil {
		return nil
	}
	return view.shards
}

// reload replaces the heaps with the owned active schedules
// due within the window, and plans the next load.
func (s *Scheduler) reload(ctx context.Context) error {
	now := time.Now().UTC()
	until := now.Add(s.window)
	schedules, err := s.storage.LoadDueSchedules(ctx, storage.DueQuery{
		Before: until,
		Shards: s.shardFilter(),
		Limit:  s.windowLimit,
	})
	if err != nil {
		s.storeError("load window", err)
		s.refillAt = now.Add(claimRetryDelay)
		return err
	}

	// More schedules are due than fit: the window ends at the
	// last one loaded, and the rest come with the next load.
	s.truncated = len(schedules) >= s.windowLimit
	if s.truncated {
		until = now
		if last := schedules[len(schedules)-1].NextRunAt; last != nil {
			until = *last
		}
	}

	s.mu.Lock()
	old := s.entries
	s.mu.Unlock()

	h := &ScheduleHeap{}
	entries := make(map[string]*HeapEntry, len(schedules))
	for _, sch := range schedules {
		if entry := s.entryFor(sch, old[sch.ID]); entry != nil {
			heap.Push(h, entry)
			entries[sch.ID] = entry
		}
	}

	s.mu.Lock()
	s.heap = h
	s.backlog = &BacklogHeap{}
	s.entries = entries
	s.mu.Unlock()

	s.horizon = until
	s.lastSync = now
	s.extensions = 0
	s.planRefill(now, until)
	return nil
}

// extend loads the schedules that entered the window since
// the last load, without reloading those already in it. A
// truncated window, or every fullReloadEvery extensions, is
// reloaded in full instead.
func (s *Scheduler) extend(ctx context.Context) error {
	if s.truncated || s.extensions >= fullReloadEvery {
		return s.reload(ctx)
	}

	now := time.Now().UTC()
	until := now.Add(s.window)
	schedules, err := s.storage.LoadDueSchedules(ctx, storage.DueQuery{
		After:  s.horizon,
		Before: until,
		Shards: s.shardFilter(),
		Limit:  s.windowLimit,
	})
	if err != nil {
		s.storeError("load window", err)
		s.refillAt = now.Add(claimRetryDelay)
		return err
	}
	if len(schedules) >= s.windowLimit {
		return s.reload(ctx)
	}

	s.mu.Lock()
	for _, sch := range schedules {
		if _, ok := s.entries[sch.ID]; ok {
			continue
		}
		if entry := s.entryFor(sch, nil); entry != nil {
			s.pushLocked(entry, false)
		}
	}
	s.mu.Unlock()

	s.horizon = until
	s.extensions++
	s.planRefill(now, until)
	return nil
}

func (s *Scheduler) planRefill(now, until time.Time) {
	s.refillAt = now.Add(s.window / 2)
	if s.truncated {
		// Reload by the end of the truncated window, or sooner
		// once the heap drains (see Run), but never in a loop.
		if limit := now.Add(claimRetryDelay); until.Before(limit) {
			until = limit
		}
		if until.Before(s.refillAt) {
			s.refillAt = until
		}
	}
}

// sync loads the schedules of the window saved since the last
// sync (by other instances) and replaces their entries.
func (s *Scheduler) sync(ctx context.Context) error {
	now := time.Now().UTC()
	schedules, err := s.storage.LoadDueSchedules(ctx, storage.DueQuery{
		Before:       s.horizon,
		Shards:       s.shardFilter(),
		Limit:        s.windowLimit,
		ChangedSince: s.lastSync.Add(-syncOverlap),
	})
	if err != nil {
		s.storeError("sync window", err)
		return err
	}
	if len(schedules) >= s.windowLimit {
		return s.reload(ctx)
	}

	s.mu.Lock()
	for _, sch := range schedules {
		old := s.entries[sch.ID]
		if old != nil && old.UpdatedAt.Equal(sch.UpdatedAt) {
			continue
		}
		if entry := s.entryFor(sch, old); entry != nil {
			s.pushLocked(entry, false)
		}
	}
	s.mu.Unlock()

	s.lastSync = now
	return nil
}
