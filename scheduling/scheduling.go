// Package scheduling runs hydra's scheduler on its own, without
// the job queue: schedules are stored, and each occurrence is
// handed to a delivery function when due and claimed only once
// delivered. Nothing but the schedules is stored.
//
// hydra-scheduler is built on it. Applications that also want
// jobs, workers and retries use the hydra package instead.
package scheduling

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/cluster"
	"github.com/zsweiter/hydra/internal/rule"
	"github.com/zsweiter/hydra/internal/scheduler"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

// DeliverFunc delivers due occurrences, in batches, and returns
// one error per occurrence (nil when all were delivered). An
// occurrence that fails is delivered again, with exponential
// backoff, and its schedule does not advance until it succeeds.
//
// An occurrence may be delivered more than once (its claim
// failed after delivery, or two instances fired it while shards
// moved), so delivery must be idempotent per occurrence: key it
// by the job's ScheduleID and RunAt, when it was due. The jobs
// are never stored: they have no ID, and their Metadata is the
// schedule's, shared, so it must not be modified.
type DeliverFunc = func(ctx context.Context, occurrences []*domain.Job) []error

// Config configures a Service. Zero values take the defaults
// documented on each field.
type Config struct {
	Store   storage.ScheduleStore // required
	Deliver DeliverFunc           // required
	Logger  logger.Logger

	// SyncInterval enables several instances sharing Store:
	// every interval each renews its membership, takes its share
	// of the shards and loads the schedules others changed.
	// Zero is for a single instance.
	SyncInterval time.Duration

	CatchUpBatch     int           // occurrences a catch-up schedule replays per claim; default 100
	Window           time.Duration // how far ahead schedules are held in memory; default 1m
	WindowLimit      int           // schedules loaded at most per window; default 10000
	FireBatch        int           // due schedules fired together; default 512
	ClaimConcurrency int           // concurrent claim round trips per batch; default 4

	// HistoryTTL deletes ended, cancelled and archived schedules
	// older than it. Zero keeps them.
	HistoryTTL time.Duration

	// HistoryRevisions deletes archived revisions beyond the
	// newest it keeps: after a change archives revision r of a
	// schedule, archives 1..(r-HistoryRevisions) are gone.
	// Zero keeps every archive. Rollbacks to purged revisions
	// fail with contract's ErrRevisionNotFound.
	HistoryRevisions int

	// DrainTimeout is how long the batch being fired when the
	// Service stops may still take to be delivered and claimed;
	// past it, its occurrences are fired again later. Default
	// 5s; negative abandons it at once.
	DrainTimeout time.Duration

	// PayloadCacheBudget is the data budget, in bytes, of the
	// strong part of the payload cache: the payloads of the
	// schedules firing recently are read again without a store
	// round trip. Past the budget they are kept only weakly,
	// reclaimed by the GC when unused. Zero takes the default
	// (16 MiB).
	PayloadCacheBudget int
}

// Service is a running scheduler.
type Service struct {
	cfg        Config
	sched      *scheduler.Scheduler
	instanceID string

	// Failed heartbeats and purges; the scheduler counts its own.
	storeErrors atomic.Int64
	purged      atomic.Int64

	stop context.CancelFunc
	wg   sync.WaitGroup
}

// New creates a Service; Start runs it.
func New(cfg Config) (*Service, error) {
	if cfg.Store == nil || cfg.Deliver == nil {
		return nil, errors.New("scheduling: Store and Deliver are required")
	}

	if cfg.Logger == nil {
		cfg.Logger = logger.DefaultLogger
	}

	sched := scheduler.New(cfg.Store, nil)
	sched.SetOutbox(false)
	sched.SetDirect(func(domain.QueueName) scheduler.DirectFunc { return cfg.Deliver })
	sched.SetCatchUpBatch(cfg.CatchUpBatch)
	sched.SetWindow(cfg.Window, cfg.WindowLimit)
	sched.SetFireBatch(cfg.FireBatch, cfg.ClaimConcurrency)
	sched.SetLogger(cfg.Logger)
	if cfg.DrainTimeout != 0 {
		sched.SetDrainTimeout(max(cfg.DrainTimeout, 0))
	}
	if cfg.PayloadCacheBudget != 0 {
		sched.SetPayloadCacheBudget(cfg.PayloadCacheBudget)
	}

	id, err := domain.New()
	if err != nil {
		return nil, err
	}

	return &Service{cfg: cfg, sched: sched, instanceID: id.String()}, nil
}

// Start loads the schedules and runs the scheduler until Stop
// or ctx ends.
func (s *Service) Start(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	s.stop = cancel

	if s.cfg.SyncInterval > 0 {
		if err := s.join(ctx); err != nil {
			cancel()
			return err
		}
	}
	if err := s.sched.Load(ctx); err != nil {
		cancel()
		return fmt.Errorf("load schedules: %w", err)
	}
	st := s.sched.Stats()
	s.cfg.Logger.Info("schedules loaded", logger.Fields{"loaded": st.Loaded, "backlog": st.Backlog, "shards": st.Shards})

	s.wg.Go(func() {
		if err := s.sched.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			s.cfg.Logger.Error(err, logger.Fields{"component": "scheduler"})
		}
	})

	if s.cfg.SyncInterval > 0 {
		cluster.Every(ctx, &s.wg, s.cfg.SyncInterval, func() {
			if err := s.join(ctx); err != nil {
				s.storeErrors.Add(1)
				s.cfg.Logger.Error(err, logger.Fields{"component": "cluster"})
			}
			s.sched.Resync()
		})
	}

	if s.cfg.HistoryTTL > 0 {
		cluster.Every(ctx, &s.wg, cluster.PurgeInterval(s.cfg.HistoryTTL), func() { s.purge(ctx) })
	}
	return nil
}

// Stop stops the scheduler and leaves the cluster at once, so
// the other instances take over its shards on their next sync.
// No new batch is fired; the one under way finishes within
// DrainTimeout. Stop returns ctx's error if ctx ends first. It
// does not close the store.
func (s *Service) Stop(ctx context.Context) error {
	if s.stop == nil {
		return nil
	}

	s.stop()
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return fmt.Errorf("scheduling: stop: %w", ctx.Err())
	}
	if s.cfg.SyncInterval > 0 {
		return s.membership().Leave(ctx)
	}
	return nil
}

func (s *Service) membership() cluster.Membership {
	return cluster.Membership{Store: s.cfg.Store, Scheduler: s.sched, InstanceID: s.instanceID, Interval: s.cfg.SyncInterval}
}

// join renews this instance's membership and takes its share of
// the shards.
func (s *Service) join(ctx context.Context) error {
	j, err := s.membership().Join(ctx)
	if err != nil {
		return err
	}
	// Logged on change only: members joining or leaving move
	// shards, and with them the schedules this instance fires.
	if j.Changed {
		s.cfg.Logger.Info("shards rebalanced", logger.Fields{
			"component": "cluster", "instance": s.instanceID, "members": j.Members, "shards": j.Shards,
		})
	}
	return nil
}

func (s *Service) purge(ctx context.Context) {
	n, err := cluster.Purge(ctx, s.cfg.Store, s.cfg.HistoryTTL)
	s.purged.Add(int64(n))
	if n > 0 {
		s.cfg.Logger.Info("history purged", logger.Fields{"component": "purge", "deleted": n})
	}
	if err != nil {
		s.storeErrors.Add(1)
		s.cfg.Logger.Error(err, logger.Fields{"component": "purge"})
	}
}

// Prepare validates the rule of schedule and sets its progress
// before it is saved: an unchanged rule keeps the progress of
// prev (the stored schedule, or nil), a new one gets its first
// occurrence. Save does not call it, so callers that decide
// what to save (versions, revisions) prepare first.
func Prepare(schedule, prev *domain.JobSchedule, now time.Time) error {
	return rule.Prepare(schedule, prev, now)
}

// FirstAfter returns the first occurrence of rule after t, as
// Resume needs it.
func FirstAfter(r domain.ScheduleRule, t time.Time) (time.Time, bool, error) {
	return rule.FirstAfter(r, t)
}

// Resume makes a paused schedule active again from its first
// occurrence after now, or finished when it has none left.
func Resume(sch *domain.JobSchedule, now time.Time) error {
	return rule.Resume(sch, now)
}

// Validate checks that a rule is well formed, parses and can
// match.
func Validate(r domain.ScheduleRule) error {
	return rule.Validate(r)
}

// ErrZoneConflict reports a rule whose expression names a zone
// other than its Timezone (see NormalizeZone).
var ErrZoneConflict = rule.ErrZoneConflict

// ErrStartConflict reports an RRULE whose DTSTART differs from
// the rule's StartAt (see NormalizeZone).
var ErrStartConflict = rule.ErrStartConflict

// NormalizeZone settles the zone of a rule given both in its
// Timezone and in its expression (an RRULE DTSTART, a cron
// CRON_TZ): a zone only in the expression becomes Timezone, two
// different ones are ErrZoneConflict, and an RRULE DTSTART or
// UNTIL without a zone is rewritten in Timezone. Call it on a
// rule received, before Validate.
func NormalizeZone(r domain.ScheduleRule) (domain.ScheduleRule, error) {
	return rule.NormalizeZone(r)
}

// Save stores prepared schedules in one round trip and makes
// the scheduler pick them up. It returns one error per schedule
// (nil, or storage.ErrStaleVersion when a newer version is
// stored); the error reports a failure of the whole call.
func (s *Service) Save(ctx context.Context, schedules []*domain.JobSchedule) ([]error, error) {
	errs, err := s.cfg.Store.SaveSchedules(ctx, schedules)
	if err != nil {
		return nil, err
	}
	if s.cfg.HistoryRevisions > 0 {
		s.trimArchives(ctx, schedules)
	}

	for i, sch := range schedules {
		if errs[i] == nil {
			s.notify(sch)
		}
	}

	return errs, nil
}

// trimArchives deletes archived revisions beyond the retention
// cap: after a change archives revision r of a schedule, its
// archives 1..(r-HistoryRevisions) are gone. Archive ids are
// `<key>#<revision>` (bridge.revisionID), so an id ending in
// #<digits> is an archive; every change archives the revision
// it replaces, so the numbers are contiguous from 1.
//
// A failed trim leaves more history than needed, never less:
// it is retried on the next Save.
func (s *Service) trimArchives(ctx context.Context, schedules []*domain.JobSchedule) {
	latest := map[string]int{} // key -> highest revision archived in this batch
	for _, sch := range schedules {
		i := strings.LastIndexByte(sch.ID, '#')
		if i < 0 {
			continue
		}

		rev, err := strconv.Atoi(sch.ID[i+1:])
		if err != nil || rev < 1 {
			continue
		}
		if key := sch.ID[:i]; rev > latest[key] {
			latest[key] = rev
		}
	}

	var stale []string
	for key, rev := range latest {
		for r := 1; r <= rev-s.cfg.HistoryRevisions; r++ {
			stale = append(stale, key+"#"+strconv.Itoa(r))
		}
	}

	if len(stale) == 0 {
		return
	}

	if err := storage.RemoveSchedules(ctx, s.cfg.Store, stale); err != nil {
		s.storeErrors.Add(1)
		s.cfg.Logger.Warn("deleting archived revisions", logger.Fields{"count": len(stale), "error": err.Error()})
		return
	}

	s.purged.Add(int64(len(stale)))
}

func (s *Service) notify(sch *domain.JobSchedule) {
	s.sched.Notify(scheduler.EventFor(sch))
}

// Load returns the stored schedules with the given IDs; missing
// ones are left out.
func (s *Service) Load(ctx context.Context, ids []string) ([]*domain.JobSchedule, error) {
	return s.cfg.Store.LoadSchedules(ctx, ids)
}

// Members pages through the IDs of a group's schedules (see
// storage.ScheduleStore.GroupMembers).
func (s *Service) Members(ctx context.Context, q storage.MemberQuery) ([]string, error) {
	return s.cfg.Store.GroupMembers(ctx, q)
}

// Delete removes schedules for good.
func (s *Service) Remove(ctx context.Context, ids []string) error {
	if err := storage.RemoveSchedules(ctx, s.cfg.Store, ids); err != nil {
		return err
	}

	for _, id := range ids {
		s.sched.Notify(scheduler.Event{Type: scheduler.EventScheduleRemoved, ScheduleID: id})
	}

	return nil
}

// Stats is a point-in-time view of the service.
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
	// whose delivery has failed several times in a row.
	Retried int64
	Stalled int64

	// StoreErrors counts failed storage operations (loads,
	// syncs, claims, heartbeats, purges); each is retried.
	StoreErrors int64
	// Purged counts history records deleted: by HistoryTTL, and
	// archived revisions beyond HistoryRevisions.
	Purged int64
	// Rezoned counts schedules whose stored next occurrence was
	// computed with other zone data (a tzdata update) and fired
	// at the one replacing it.
	Rezoned int64
}

// Stats returns the current figures. Safe to call from any
// goroutine.
func (s *Service) Stats() Stats {
	st := s.sched.Stats()
	return Stats{
		Loaded: st.Loaded, Backlog: st.Backlog, Shards: st.Shards,
		Claimed: st.Claimed, Lost: st.Lost, Delivered: st.Delivered, Outboxed: st.Outboxed,
		Retried: st.Retried, Stalled: st.Stalled,
		StoreErrors: st.StoreErrors + s.storeErrors.Load(),
		Purged:      s.purged.Load(),
		Rezoned:     st.Rezoned,
	}
}
