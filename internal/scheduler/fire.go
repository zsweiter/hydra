package scheduler

import (
	"context"
	"maps"
	"sync"

	"time"

	"github.com/zsweiter/hydra/domain"

	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

// firing is an entry being fired and the claim it makes.
type firing struct {
	entry  *HeapEntry
	claim  storage.Claim
	behind bool
	// direct marks the jobs handed to a DirectFunc, and failed
	// those it could not deliver.
	direct []*domain.Job
	failed []bool
	// hold keeps the claim back: without the outbox, some of
	// its occurrences were not delivered.
	hold bool
}

// batchAlloc allocates the firings and jobs of one batch
// together, instead of one by one: most occurrences make one
// firing and one job. Nothing is reused, so jobs kept for a
// retry, or stored, stay valid.
// Each slice is made on first use, sized for the batch.
type batchAlloc struct {
	n       int
	firings []firing
	jobs    []domain.Job
	ptrs    []*domain.Job
}

func newBatchAlloc(n int) *batchAlloc {
	return &batchAlloc{n: n}
}

// firing and job copy their argument: returning its address
// would make it escape, a heap allocation on every call.
func (a *batchAlloc) firing(f firing) *firing {
	if a != nil && a.firings == nil {
		a.firings = make([]firing, 0, a.n)
	}
	if a == nil || len(a.firings) == cap(a.firings) {
		p := new(firing)
		*p = f
		return p
	}

	a.firings = append(a.firings, f)
	return &a.firings[len(a.firings)-1]
}

func (a *batchAlloc) job(j domain.Job) *domain.Job {
	if a != nil && a.jobs == nil {
		a.jobs = make([]domain.Job, 0, a.n)
	}
	if a == nil || len(a.jobs) == cap(a.jobs) {
		p := new(domain.Job)
		*p = j
		return p
	}

	a.jobs = append(a.jobs, j)
	return &a.jobs[len(a.jobs)-1]
}

// one returns a slice holding job alone; appending to it
// copies, so it never overwrites the next one's.
func (a *batchAlloc) one(job *domain.Job) []*domain.Job {
	if a != nil && a.ptrs == nil {
		a.ptrs = make([]*domain.Job, 0, a.n)
	}
	if a == nil || len(a.ptrs) == cap(a.ptrs) {
		return []*domain.Job{job}
	}

	a.ptrs = append(a.ptrs, job)
	n := len(a.ptrs)
	return a.ptrs[n-1 : n : n]
}

// fire claims the occurrences of a batch of due entries.
func (s *Scheduler) fire(ctx context.Context, batch []*HeapEntry) {
	now := time.Now().UTC()
	s.alloc = newBatchAlloc(len(batch))
	defer func() { s.alloc = nil }()

	firings := make([]*firing, 0, len(batch))
	load := make([]*HeapEntry, 0, len(batch))
	for _, entry := range batch {
		// A claim whose write failed, or whose delivery is
		// unfinished, is retried as it was. One waiting for a
		// delivery is checked against storage first, so a
		// schedule removed or claimed meanwhile stops retrying.
		if entry.pending == nil || entry.undelivered != nil {
			load = append(load, entry)
		}
	}

	var loaded map[string]*domain.JobSchedule
	if len(load) > 0 {
		var err error
		if loaded, err = s.loadByID(ctx, load); err != nil {
			s.storeError("load due schedules", err, logger.Fields{"schedules": len(load)})
			for _, entry := range batch {
				s.retry(entry, now)
			}
			return
		}
	}

	for _, entry := range batch {
		sch := loaded[entry.ScheduleID]
		switch {
		case entry.pending == nil:
			if f := s.prepare(entry, sch, now); f != nil {
				firings = append(firings, f)
			}
		case entry.undelivered != nil && !stillDue(sch, entry):
			s.recovered(entry)
			entry.pending = nil
			if sch == nil {
				s.forget(entry.ScheduleID)
			} else {
				s.adopt(sch)
			}
		default:
			if entry.undelivered != nil && !sch.UpdatedAt.Equal(entry.UpdatedAt) {
				// Saved since they were built, e.g. its data
				// changed on another instance: occurrences not
				// delivered yet carry the current data.
				for _, job := range entry.undelivered {
					job.Data, job.Metadata = sch.Data, sch.Metadata
				}
			}
			firings = append(firings, s.alloc.firing(firing{entry: entry, claim: *entry.pending, behind: entry.inBacklog}))
		}
	}
	if len(firings) == 0 {
		return
	}

	s.deliver(ctx, firings)

	// Claims held back wait for their undelivered occurrences,
	// with backoff; the rest are written.
	var held []*firing
	ready := make([]*firing, 0, len(firings))
	for _, f := range firings {
		if f.hold {
			held = append(held, f)
		} else {
			ready = append(ready, f)
		}
	}
	for _, f := range held {
		claim := f.claim
		f.entry.pending = &claim
		s.backoff(f.entry, now)
	}
	firings = ready
	if len(firings) == 0 {
		return
	}

	results, errs := s.claim(ctx, firings)

	var lost []string
	stored := false
	var claimErr error
	failed := 0
	for i, f := range firings {
		entry := f.entry
		switch {
		case errs[i] != nil:
			// Logged once per batch: a store outage fails every
			// claim of it with the same error.
			claimErr = errs[i]
			failed++
			// Retry later, still claiming the same occurrence.
			claim := f.claim
			entry.pending = &claim
			s.retry(entry, now)

		case !results[i]:
			// Another instance got there first, or the schedule
			// changed: follow the state persisted.
			entry.pending = nil
			s.recovered(entry)
			s.stats.lost.Add(1)
			lost = append(lost, entry.ScheduleID)

		default:
			entry.pending = nil
			s.recovered(entry)
			s.stats.claimed.Add(int64(f.claim.Generated))
			stored = stored || len(f.claim.Jobs) > 0
			s.advance(entry, f.claim.Next, f.claim.Generated, f.behind)
		}
	}
	if claimErr != nil {
		s.storeError("claim occurrences", claimErr, logger.Fields{"schedules": failed})
	}

	if stored && s.signal != nil {
		s.signal()
	}
	if len(lost) > 0 {
		s.follow(ctx, lost)
	}
}

// stillDue reports whether sch is active and still expects the
// occurrence entry is about to claim.
func stillDue(sch *domain.JobSchedule, entry *HeapEntry) bool {
	return sch != nil && sch.Status == domain.ScheduleActive &&
		(sch.NextRunAt == nil || sch.NextRunAt.UnixMilli() == time.Unix(0, entry.ClaimNanos).UnixMilli())
}

// loadByID loads the schedules of entries, payload included.
//
// With a store that loads schedules without their payload
// (storage.LightScheduleLoader), schedules whose payload is
// cached for their current revision are read light, and only
// the others in full: a schedule firing often is not read and
// decoded whole every time.
func (s *Scheduler) loadByID(ctx context.Context, entries []*HeapEntry) (map[string]*domain.JobSchedule, error) {
	light, canLight := s.storage.(storage.LightScheduleLoader)
	var full, cached []string
	for _, e := range entries {
		if canLight && s.payloads.has(e.ScheduleID) {
			cached = append(cached, e.ScheduleID)
		} else {
			full = append(full, e.ScheduleID)
		}
	}

	byID := make(map[string]*domain.JobSchedule, len(entries))
	if len(cached) > 0 {
		schedules, err := light.LoadSchedulesLight(ctx, cached)
		if err != nil {
			return nil, err
		}
		for _, sch := range schedules {
			if s.payloads.fill(sch) {
				byID[sch.ID] = sch
			} else {
				// Saved again since: read it in full.
				full = append(full, sch.ID)
			}
		}
	}
	if len(full) > 0 {
		schedules, err := s.storage.LoadSchedules(ctx, full)
		if err != nil {
			return nil, err
		}
		for _, sch := range schedules {
			byID[sch.ID] = sch
			if canLight && sch.Status == domain.ScheduleActive {
				s.payloads.put(sch)
			}
		}
	}
	return byID, nil
}

// prepare checks a due entry against its stored schedule and
// builds its occurrences. It returns nil when the entry must
// not fire: the schedule was removed, paused or finished, or
// its occurrence was claimed or moved meanwhile.
func (s *Scheduler) prepare(entry *HeapEntry, sch *domain.JobSchedule, now time.Time) *firing {
	if sch == nil || sch.Status != domain.ScheduleActive || sch.ShouldFinish() {
		s.forget(entry.ScheduleID)
		return nil
	}

	// Stores persist milliseconds: compare at that precision.
	if sch.NextRunAt != nil && sch.NextRunAt.UnixMilli() != time.Unix(0, entry.ClaimNanos).UnixMilli() {
		s.adopt(sch)
		return nil
	}

	if !sch.UpdatedAt.Equal(entry.UpdatedAt) || entry.compiled == nil {
		c, ok := s.compile(sch)
		if !ok {
			s.forget(entry.ScheduleID)
			return nil
		}
		entry.refresh(sch, c)
	}
	entry.GeneratedJobs = sch.GeneratedJobs

	claimTime := time.Unix(0, entry.ClaimNanos)
	occurrence := claimTime
	if entry.rezoned {
		occurrence = time.Unix(0, entry.NextRunNanos)
	}
	jobs, next, behind := s.occurrences(entry, sch, occurrence, now)

	return s.alloc.firing(firing{
		entry:  entry,
		behind: behind,
		claim: storage.Claim{
			ScheduleID: entry.ScheduleID,
			Expected:   claimTime,
			Next:       next,
			Generated:  len(jobs),
			Jobs:       jobs,
		},
	})
}

// deliver hands the jobs of queues delivered directly to their
// DirectFunc, one call per queue. With the outbox, each claim
// keeps only the jobs that could not be delivered; without it,
// a claim with undelivered jobs is held back (see SetOutbox).
func (s *Scheduler) deliver(ctx context.Context, firings []*firing) {
	type pos struct{ f, j int }
	byQueue := make(map[domain.QueueName][]pos)
	for fi, f := range firings {
		if s.direct(f.entry.Queue) == nil {
			continue
		}
		switch {
		case f.entry.undelivered != nil:
			// A retry delivers what is left, as it was built.
			f.direct = f.entry.undelivered
		case f.entry.pending != nil:
			continue
		default:
			f.direct = f.claim.Jobs
		}
		for ji := range f.direct {
			byQueue[f.entry.Queue] = append(byQueue[f.entry.Queue], pos{fi, ji})
		}
	}

	// One backing array for every firing's failed flags.
	var flags []bool
	for queue, positions := range byQueue {
		jobs := make([]*domain.Job, len(positions))
		for i, p := range positions {
			jobs[i] = firings[p.f].direct[p.j]
		}

		errs := s.direct(queue)(ctx, jobs)

		for i, p := range positions {
			f := firings[p.f]
			if f.failed == nil {
				if len(flags) < len(f.direct) {
					flags = make([]bool, max(len(f.direct), len(positions)-i))
				}
				f.failed, flags = flags[:len(f.direct):len(f.direct)], flags[len(f.direct):]
			}
			f.failed[p.j] = i < len(errs) && errs[i] != nil
		}
	}

	for _, f := range firings {
		if f.failed == nil {
			continue
		}
		var failed []*domain.Job
		for j, job := range f.direct {
			if f.failed[j] {
				failed = append(failed, job)
			}
		}
		s.stats.delivered.Add(int64(len(f.direct) - len(failed)))

		if s.outbox {
			s.stats.outboxed.Add(int64(len(failed)))
			f.claim.Jobs = failed
			continue
		}
		f.claim.Jobs = nil
		if len(failed) > 0 {
			f.hold = true
			f.entry.undelivered = failed
		} else {
			f.entry.undelivered = nil
		}
	}
}

// claim writes the claims of firings, split over up to
// concurrency round trips.
func (s *Scheduler) claim(ctx context.Context, firings []*firing) ([]bool, []error) {
	n := len(firings)
	results := make([]bool, n)
	errs := make([]error, n)

	conc := s.concurrency
	if l, ok := s.storage.(storage.ClaimConcurrencyLimiter); ok && l.MaxClaimConcurrency() > 0 {
		conc = min(conc, l.MaxClaimConcurrency())
	}
	chunks := min(conc, n)
	if chunks == 1 {
		// One round trip: no goroutine needed.
		claims := make([]storage.Claim, n)
		for i, f := range firings {
			claims[i] = f.claim
		}
		ok, err := s.storage.ClaimOccurrences(ctx, claims)
		for i := range claims {
			if err != nil {
				errs[i] = err
			} else {
				results[i] = ok[i]
			}
		}
		return results, errs
	}
	size := (n + chunks - 1) / chunks

	var wg sync.WaitGroup
	for lo := 0; lo < n; lo += size {
		hi := min(lo+size, n)
		wg.Go(func() {
			claims := make([]storage.Claim, hi-lo)
			for i := range claims {
				claims[i] = firings[lo+i].claim
			}
			ok, err := s.storage.ClaimOccurrences(ctx, claims)
			for i := range claims {
				if err != nil {
					errs[lo+i] = err
				} else {
					results[lo+i] = ok[i]
				}
			}
		})
	}
	wg.Wait()

	return results, errs
}

// stallAfter is how many failed deliveries in a row make a
// schedule count as stalled.
const stallAfter = 10

// maxRetryDelay caps the backoff of failed deliveries.
const maxRetryDelay = time.Minute

// backoff puts an entry whose delivery failed back to fire
// again after an exponential delay, still delivering the same
// occurrences.
func (s *Scheduler) backoff(entry *HeapEntry, now time.Time) {
	entry.failures++
	s.stats.retried.Add(1)
	if entry.failures == stallAfter {
		s.stats.stalled.Add(1)
		s.log.Warn("delivery stalled, retrying every minute", logger.Fields{"schedule": entry.ScheduleID, "failures": entry.failures})
	} else if entry.failures < stallAfter {
		s.log.Debug("delivery failed, retrying", logger.Fields{"schedule": entry.ScheduleID, "failures": entry.failures})
	}
	delay := maxRetryDelay
	if entry.failures < 7 {
		delay = min(claimRetryDelay<<(entry.failures-1), maxRetryDelay)
	}
	entry.NextRunNanos = now.Add(delay).UnixNano()
	s.push(entry, entry.inBacklog)
}

// recovered resets the failure count of an entry delivered.
func (s *Scheduler) recovered(entry *HeapEntry) {
	if entry.failures >= stallAfter {
		s.stats.stalled.Add(-1)
		s.log.Info("delivery recovered", logger.Fields{"schedule": entry.ScheduleID, "failures": entry.failures})
	}
	entry.failures = 0
	entry.undelivered = nil
}

// retry puts an entry back to fire again after a storage
// error, still claiming the same occurrence.
func (s *Scheduler) retry(entry *HeapEntry, now time.Time) {
	entry.NextRunNanos = now.Add(claimRetryDelay).UnixNano()
	s.push(entry, entry.inBacklog)
}

// advance moves a claimed entry to its next occurrence.
func (s *Scheduler) advance(entry *HeapEntry, next time.Time, generated int, behind bool) {
	entry.GeneratedJobs += generated
	if next.IsZero() || entry.finished() {
		s.forget(entry.ScheduleID)
		return
	}

	entry.NextRunNanos = next.UnixNano()
	entry.ClaimNanos = entry.NextRunNanos
	entry.rezoned = false

	switch {
	case behind:
		s.push(entry, true)
	case next.After(s.horizon) || !s.owns(entry.ScheduleID):
		// Loaded again when the window reaches it, by the
		// instance owning its shard.
		s.forget(entry.ScheduleID)
	default:
		s.push(entry, false)
	}
}

// occurrences builds the jobs of the occurrence due at
// claimTime under the entry's misfire policy, and returns the
// occurrence to claim next (zero when the schedule ends).
//
// A catch-up generates at most catchUpBatch jobs, in order.
// When occurrences up to now remain, behind is true and next
// is the first of them, persisted so the replay resumes there,
// on this instance or another, even after a restart.
func (s *Scheduler) occurrences(entry *HeapEntry, sch *domain.JobSchedule, claimTime, now time.Time) (jobs []*domain.Job, next time.Time, behind bool) {
	c := entry.compiled

	switch entry.MisfirePolicy {
	case domain.MisfireCatchUp:
		limit := s.catchUpBatch
		if r := entry.remaining(); r >= 0 {
			limit = min(limit, r)
		}
		t := claimTime
		for !t.After(now) {
			if len(jobs) == limit {
				return jobs, t, true
			}
			jobs = append(jobs, s.buildJob(entry, sch, t))
			n, ok := c.Next(t)
			if !ok {
				return jobs, time.Time{}, false
			}
			t = n
		}
		return jobs, t, false

	case domain.MisfireRunOnce:
		if claimTime.Before(now.Add(-misfireGrace)) {
			jobs = s.alloc.one(s.buildJob(entry, sch, now))
		} else {
			jobs = s.alloc.one(s.buildJob(entry, sch, claimTime))
		}

	default:
		// MisfireSkip: a late timer within the grace window
		// still fires; an occurrence missed during downtime
		// does not.
		if !claimTime.Before(now.Add(-misfireGrace)) {
			jobs = s.alloc.one(s.buildJob(entry, sch, claimTime))
		}
	}

	// Calculate next occurrence from now, not from the
	// job's RunAt time. This prevents busy-looping when
	// the timer fired late (e.g. sub-ms intervals on a
	// ms-precision timer).
	next, ok := c.Next(now)
	if !ok {
		return jobs, time.Time{}, false
	}
	return jobs, next, false
}

func (s *Scheduler) buildJob(entry *HeapEntry, sch *domain.JobSchedule, runAt time.Time) *domain.Job {
	if !s.outbox && s.direct(sch.Queue) != nil {
		// Delivered directly and never stored: no id, and the
		// schedule's metadata shared, read-only. RunAt is when
		// the occurrence was due.
		return s.alloc.job(domain.Job{
			Name:       sch.Name,
			Queue:      sch.Queue,
			Data:       sch.Data,
			Metadata:   sch.Metadata,
			Priority:   entry.Priority,
			RunAt:      runAt,
			Status:     domain.StatusPending,
			ScheduleID: &entry.ScheduleID,
			Group:      sch.Group,
		})
	}

	id, _ := domain.New()

	metadata := make(map[string]string, len(sch.Metadata)+1)
	maps.Copy(metadata, sch.Metadata)
	metadata[domain.MetadataScheduledFor] = runAt.UTC().Format(time.RFC3339Nano)

	return &domain.Job{
		ID:         id.String(),
		Name:       sch.Name,
		Queue:      sch.Queue,
		Data:       sch.Data,
		Metadata:   metadata,
		Priority:   entry.Priority,
		RunAt:      runAt,
		Status:     domain.StatusPending,
		ScheduleID: &entry.ScheduleID,
		Group:      sch.Group,

		MaxAttempts: s.maxAttempts,
		Backoff:     domain.DefaultBackoff(),
	}
}
