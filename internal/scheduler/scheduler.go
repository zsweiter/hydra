package scheduler

import (
	"container/heap"
	"context"

	"sync"
	"sync/atomic"

	"time"

	"github.com/zsweiter/hydra/domain"

	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

// shardView is the immutable snapshot of the shards one
// instance owns. shards nil (as does set) is every shard.
type shardView struct {
	shards []int
	set    *[domain.ShardCount]bool
}

// misfireGrace is how late an occurrence may fire and still
// count as on time rather than as a misfire.
const misfireGrace = time.Minute

// claimRetryDelay is how long the scheduler waits before
// retrying a claim or a window load that failed with a
// storage error.
const claimRetryDelay = time.Second

// syncOverlap widens each sync's ChangedSince, so a change
// saved by an instance whose clock runs behind is not missed.
const syncOverlap = 5 * time.Second

// fullReloadEvery is how many window extensions run between
// two full reloads. Extensions only add what entered the
// window; the full reload is a safety net that also drops
// what changed unnoticed.
const fullReloadEvery = 20

// Defaults of the scheduler settings.
const (
	DefaultWindow       = time.Minute
	DefaultWindowLimit  = 10_000
	DefaultCatchUpBatch = 100
	DefaultFireBatch    = 512
	DefaultConcurrency  = 4
	// DefaultDrainTimeout bounds how long a batch being fired
	// when Run's context ends may still take (SetDrainTimeout).
	DefaultDrainTimeout = 5 * time.Second
)

// backlogEvery is how many due occurrences may fire in a row
// while a catch-up backlog waits. Due occurrences go first, so
// a backlog delays them by at most one slice every
// backlogEvery, and a busy schedule set cannot starve the
// backlog either.
const backlogEvery = 8

// SignalFunc is a lightweight notification callback used
// to wake up another actor (e.g. the Dispatcher).
type SignalFunc func()

// DirectFunc delivers the jobs of due occurrences directly,
// before they are claimed, and returns one error per job (nil
// for all delivered). Delivered occurrences are claimed
// without storing a job; failed ones are stored with the
// claim and go through the job queue (retries, dead letters).
//
// A delivered occurrence whose claim then fails may be
// delivered again, by this instance or another, so delivery
// must be idempotent per job (e.g. keyed by the schedule and
// MetadataScheduledFor).
type DirectFunc func(ctx context.Context, jobs []*domain.Job) []error

// Scheduler is an idle-first actor that transforms schedules
// into executable jobs.
//
// It keeps in memory only the schedules due within a time
// window (see SetWindow), ordered in a ScheduleHeap, without
// their payload. The window is extended from storage before it
// runs out, so memory stays bounded by the window, not by the
// schedule count or size.
//
// Due schedules fire in batches: their payloads are loaded in
// one round trip, their occurrences are optionally delivered
// directly (SetDirect), and the claims are written in a few
// concurrent round trips (SetFireBatch).
//
// Catch-up schedules that fell behind (e.g. after downtime)
// are replayed in batches from a separate BacklogHeap, time
// sliced with the on-time occurrences (see SetCatchUpBatch).
//
// Everything but Signal, Notify, Resync, SetShards and Stats
// runs on the goroutine of Run.
type Scheduler struct {
	storage storage.ScheduleStore
	signal  SignalFunc
	direct  func(domain.QueueName) DirectFunc

	// badRules holds, by schedule ID, the UpdatedAt of the
	// revisions whose stored rule did not compile, so each is
	// logged once rather than on every load.
	badRulesMu sync.Mutex
	badRules   map[string]time.Time

	// mu guards the heaps, entries and firing.
	mu      sync.Mutex
	heap    *ScheduleHeap
	backlog *BacklogHeap
	entries map[string]*HeapEntry // by schedule ID, in either heap
	// firing holds the IDs of the batch being fired, out of the
	// heaps until they are pushed back or forgotten.
	firing map[string]struct{}

	// shard is the immutable snapshot of the shards this
	// instance owns: replaced on membership changes (see
	// SetShards), read lock-free by every window load and
	// ownership check. nil, as after New, is every shard.
	shard atomic.Pointer[shardView]

	// horizon is how far the loaded window reaches: every
	// owned active schedule due by then is in a heap. An
	// occurrence past it is dropped and loaded again later.
	horizon  time.Time
	refillAt time.Time
	// truncated is set when the last load hit windowLimit; the
	// window then reloads in full as soon as the heap drains.
	truncated  bool
	extensions int
	dueStreak  int
	// lastSync is when the window last caught up with storage;
	// a sync loads what changed since.
	lastSync time.Time

	sigChan    chan struct{}
	resyncChan chan struct{}
	reloadChan chan struct{}

	// events is a lock-free queue drained by Run: a burst of
	// schedule changes must never be dropped.
	events eventQueue

	// maxAttempts is applied to generated jobs, which would
	// otherwise be dead-lettered on their first failure.
	maxAttempts  int
	catchUpBatch int
	window       time.Duration
	windowLimit  int
	fireBatch    int
	concurrency  int
	drainTimeout time.Duration

	// outbox stores the occurrences a DirectFunc failed to
	// deliver as jobs. Without it they are delivered again,
	// with backoff, and claimed only once all are delivered.
	outbox bool

	stats counters

	// alloc batches the allocations of the batch being fired.
	alloc *batchAlloc

	// payloads keeps the payload of recently fired schedule
	// revisions; only Run's goroutine uses it.
	payloads payloadCache

	log logger.Logger
}

// New creates a new Scheduler.
//
// The signal callback is invoked whenever the Scheduler
// stores new jobs, so the Dispatcher can be woken up.
func New(s storage.ScheduleStore, signal SignalFunc) *Scheduler {
	sched := &Scheduler{
		storage: s,
		signal:  signal,
		direct:  func(domain.QueueName) DirectFunc { return nil },
		heap:    &ScheduleHeap{},
		backlog: &BacklogHeap{},
		entries: make(map[string]*HeapEntry),
		firing:  make(map[string]struct{}),

		sigChan:    make(chan struct{}, 1),
		resyncChan: make(chan struct{}, 1),
		reloadChan: make(chan struct{}, 1),

		catchUpBatch: DefaultCatchUpBatch,
		window:       DefaultWindow,
		windowLimit:  DefaultWindowLimit,
		fireBatch:    DefaultFireBatch,
		concurrency:  DefaultConcurrency,
		drainTimeout: DefaultDrainTimeout,
		outbox:       true,
		log:          logger.Nop(),
	}

	sched.payloads = newPayloadCache()
	return sched
}

// Signal wakes the Scheduler to re-evaluate its heap.
// This is called by the Queue when schedules change.
func (s *Scheduler) Signal() {
	select {
	case s.sigChan <- struct{}{}:
	default:
		// drop duplicate signal
	}
}

// Resync asks the scheduler to load the schedules of its
// window changed since the last sync. Instances sharing a
// storage call it periodically to pick up schedules added or
// changed by others; removals are noticed when they would
// fire.
func (s *Scheduler) Resync() {
	select {
	case s.resyncChan <- struct{}{}:
	default:
	}
}

// Load initialises the Scheduler from storage.
// Must be called before Run.
func (s *Scheduler) Load(ctx context.Context) error {
	return s.reload(ctx)
}

// Run starts the scheduler loop. Blocks until the context
// is cancelled.
//
// A batch being fired when ctx ends is finished, not abandoned
// between delivery and claim, where its occurrences would be
// delivered again by whoever fires them next: it keeps a
// context of its own for up to the drain timeout
// (SetDrainTimeout). No new batch starts.
func (s *Scheduler) Run(ctx context.Context) error {
	work, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	stopDrain := context.AfterFunc(ctx, func() { time.AfterFunc(s.drainTimeout, cancelWork) })
	defer stopDrain()

	// One timer for the whole loop, reset on every wait.
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.drainEvents(ctx)

		select {
		// Store errors are logged inside and retried by the loop.
		case <-s.reloadChan:
			_ = s.reload(ctx)
			continue
		case <-s.resyncChan:
			_ = s.sync(ctx)
			continue
		default:
		}

		now := time.Now()
		if s.truncated && s.idle() {
			_ = s.reload(ctx) // logged by reload; retried
			continue
		}
		if !now.Before(s.refillAt) {
			_ = s.extend(ctx) // logged by extend; retried
			continue
		}

		if batch := s.nextBatch(now); len(batch) > 0 {
			s.fire(work, batch)
			s.mu.Lock()
			clear(s.firing)
			s.mu.Unlock()
			continue
		}

		wait := s.refillAt.Sub(now)
		s.mu.Lock()
		if top := s.heap.Peek(); top != nil {
			wait = min(wait, time.Duration(top.NextRunNanos-now.UnixNano()))
		}
		s.mu.Unlock()

		timer.Reset(max(wait, 0))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.sigChan:
			timer.Stop()
		case <-s.reloadChan:
			timer.Stop()
			_ = s.reload(ctx) // logged by reload; retried
		case <-s.resyncChan:
			timer.Stop()
			_ = s.sync(ctx) // logged by sync; retried
		case <-timer.C:
		}
	}
}

// idle reports whether nothing is left to fire in the window.
func (s *Scheduler) idle() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.heap.Len() == 0 && s.backlog.Len() == 0
}

// nextBatch pops the entries to fire now, up to the fire
// batch: due occurrences, and catch-up backlog slices when
// nothing is due or after backlogEvery due occurrences in a
// row. A catch-up entry weighs as many occurrences as it may
// replay, so a batch never grows into a huge write, and a
// batch only takes backlog slices of one priority, so a less
// important backlog waits for the more important ones.
func (s *Scheduler) nextBatch(now time.Time) []*HeapEntry {
	s.mu.Lock()
	defer s.mu.Unlock()

	var batch []*HeapEntry
	weight := 0
	late := now.Add(-misfireGrace).UnixNano()
	backlogPriority, tookBacklog := 0, false
	for weight < s.fireBatch {
		fromBacklog := s.backlogTurnLocked(now)
		if fromBacklog && tookBacklog && s.backlog.Peek().Priority != backlogPriority {
			if !s.dueLocked(now) {
				break
			}
			fromBacklog = false
		}

		var entry *HeapEntry
		if fromBacklog {
			s.dueStreak = 0
			entry = heap.Pop(s.backlog).(*HeapEntry)
			backlogPriority, tookBacklog = entry.Priority, true
		} else if s.dueLocked(now) {
			s.dueStreak++
			entry = heap.Pop(s.heap).(*HeapEntry)
		} else {
			break
		}

		delete(s.entries, entry.ScheduleID)
		s.firing[entry.ScheduleID] = struct{}{}

		batch = append(batch, entry)
		if entry.MisfirePolicy == domain.MisfireCatchUp && entry.ClaimNanos < late {
			weight += s.catchUpBatch
		} else {
			weight++
		}
	}
	return batch
}

func (s *Scheduler) dueLocked(now time.Time) bool {
	return s.heap.Len() > 0 && s.heap.Peek().NextRunNanos <= now.UnixNano()
}

// backlogTurnLocked reports whether the next entry comes from
// the backlog: when nothing is due, or after backlogEvery due
// occurrences in a row.
func (s *Scheduler) backlogTurnLocked(now time.Time) bool {
	return s.backlog.Len() > 0 && (!s.dueLocked(now) || s.dueStreak >= backlogEvery)
}
