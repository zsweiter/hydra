package hydra

import (
	"context"

	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/cluster"
	"github.com/zsweiter/hydra/internal/dispatcher"

	"github.com/zsweiter/hydra/internal/scheduler"
	"github.com/zsweiter/hydra/internal/worker"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/memory"
)

// Config holds all configuration for a hydra instance.
type Config struct {
	MaxRetries int

	// Config for elastic worker pool
	MinWorkers       int
	MaxWorkers       int
	ScaleUpThreshold float64 // channel occupancy (0.0–1.0) to trigger scale-up; default 0.25
	ScaleDownIdle    time.Duration

	BatchSize int
	LeaseTTL  time.Duration

	// SyncInterval enables running several instances against a
	// shared storage (e.g. Redis). Every interval each instance
	// reloads schedules changed by others, recovers jobs whose
	// lease expired (a crashed instance) and checks for jobs
	// submitted elsewhere. Zero, the default, is for a single
	// instance and keeps the queue fully idle.
	SyncInterval time.Duration

	// CatchUpBatch caps the occurrences a catch-up schedule
	// generates per claim after falling behind (e.g. downtime).
	// The rest are replayed in order, batch by batch, time
	// sliced with on-time occurrences; schedules with a lower
	// Priority value catch up first. Default 100.
	CatchUpBatch int

	// ScheduleWindow is how far ahead schedules are loaded into
	// memory, and ScheduleWindowLimit how many at most per load.
	// The window is reloaded before it runs out, so memory
	// grows with the schedules due soon, not with all of them.
	// Defaults 1m and 10000.
	ScheduleWindow      time.Duration
	ScheduleWindowLimit int

	// FireBatch is how many due schedules fire together: their
	// payloads are loaded in one round trip and their claims
	// written in ClaimConcurrency concurrent ones. Defaults 512
	// and 4.
	FireBatch        int
	ClaimConcurrency int

	// HistoryTTL deletes completed jobs, and finished, cancelled
	// and archived schedules, once they are older than it. Zero,
	// the default, keeps history forever.
	HistoryTTL time.Duration

	Logger  logger.Logger
	Storage storage.Storage
}

// Producer is the public API for submitting and managing jobs.
type Producer interface {
	Submit(
		ctx context.Context,
		queue QueueName,
		job Job,
	) error

	// RemoveJob deletes a job of queue not started yet: pending
	// or scheduled. It fails with storage.ErrJobNotFound for a
	// job not in queue, and storage.ErrJobNotRemovable once it
	// is processing or completed.
	RemoveJob(
		ctx context.Context,
		queue QueueName,
		jobID string,
	) error

	UpsertSchedule(
		ctx context.Context,
		queue QueueName,
		schedule JobSchedule,
	) error

	// CancelSchedule stops a schedule for good and keeps its
	// record, with status ScheduleCancelled, as history. Jobs
	// already generated are unaffected.
	CancelSchedule(
		ctx context.Context,
		queue QueueName,
		scheduleID string,
	) error

	// RemoveSchedule removes a schedule record for good, unlike
	// CancelSchedule, which keeps it as history. Jobs already
	// generated are unaffected.
	RemoveSchedule(
		ctx context.Context,
		queue QueueName,
		scheduleID string,
	) error

	PauseSchedule(
		ctx context.Context,
		queue QueueName,
		scheduleID string,
	) error

	ResumeSchedule(
		ctx context.Context,
		queue QueueName,
		scheduleID string,
	) error

	// PauseGroup, ResumeGroup, CancelGroup and RemoveGroup do
	// what PauseSchedule, ResumeSchedule, CancelSchedule and
	// RemoveSchedule do, to every schedule of a group at the
	// time of the call, and return how many they changed.
	// ResumeGroup resumes only the schedules PauseGroup paused,
	// not those paused one by one. Schedules saved with a
	// Version are left out (see ErrStaleVersion), but by
	// RemoveGroup.
	PauseGroup(ctx context.Context, group string) (int, error)
	ResumeGroup(ctx context.Context, group string) (int, error)
	CancelGroup(ctx context.Context, group string) (int, error)
	RemoveGroup(ctx context.Context, group string) (int, error)
}

// Consumer is the public API for registering workers.
type Consumer interface {
	Handle(queue QueueName, worker Worker)
	Process(queue QueueName, processor Processor)

	// HandleDirect delivers the jobs schedules generate for
	// queue as soon as they are due, in batches, before they
	// are stored: a delivered occurrence is only recorded in
	// its schedule's progress, with no job, no history and no
	// worker round trip. Jobs it fails to deliver are stored
	// and processed by the queue's Worker (retries, dead
	// letters), which must be registered too.
	//
	// An occurrence may be delivered twice when its claim fails
	// after delivery or instances overlap, so delivery must be
	// idempotent, e.g. keyed by ScheduleID and
	// MetadataScheduledFor. Call it before Start.
	HandleDirect(queue QueueName, worker DirectWorker)
}

// Queue is the single public entry point for hydra.
//
// It coordinates the Scheduler, Dispatcher, and Worker Pool.
type Queue interface {
	Producer
	Consumer

	Start(ctx context.Context) error
	Stop(ctx context.Context) error

	Pause(ctx context.Context, queue QueueName) error
	Resume(ctx context.Context, queue QueueName) error

	Stats(ctx context.Context) (StatsSnapshot, error)

	Inspector
}

// Inspector reads schedules, their history and the
// dead-letter queue, and requeues dead letters. It works
// without Start, e.g. from an admin command.
type Inspector interface {
	GetSchedule(ctx context.Context, scheduleID string) (*JobSchedule, error)

	// ListSchedules includes finished and cancelled schedules,
	// kept as history.
	ListSchedules(ctx context.Context, query ScheduleQuery) ([]*JobSchedule, error)

	// ListJobs returns the jobs of a schedule or of a group.
	ListJobs(ctx context.Context, query JobQuery) ([]*Job, error)

	// GroupStats counts the schedules and jobs of a group by
	// status, and GroupMembers pages through its schedule IDs.
	GroupStats(ctx context.Context, group string) (GroupStats, error)
	GroupMembers(ctx context.Context, query MemberQuery) ([]string, error)

	ListDLQ(ctx context.Context, queue QueueName) ([]DeadLetter, error)
	RequeueDLQ(ctx context.Context, jobID string) error
}

type queue struct {
	direct     sync.Map // QueueName -> DirectWorker
	storage    storage.Storage
	scheduler  *scheduler.Scheduler
	dispatcher *dispatcher.Dispatcher
	pool       *worker.Pool
	registry   *worker.Registry
	isRunning  atomic.Bool
	stopFunc   context.CancelFunc
	done       chan struct{}
	cfg        Config
	wg         sync.WaitGroup

	// instanceID identifies this instance among those sharing
	// the storage, which split the schedule shards.
	instanceID string

	// dataMu serialises this instance's data changes, so two
	// patches of one schedule both apply.
	dataMu sync.Mutex
}

// New creates a new hydra queue instance.
func New(cfg Config) *queue {
	if cfg.Storage == nil {
		cfg.Storage = memory.New()
	}
	if cfg.Logger == nil {
		cfg.Logger = logger.DefaultLogger
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 10
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 30 * time.Second
	}
	if cfg.MinWorkers <= 0 {
		cfg.MinWorkers = 1
	}
	if cfg.MaxWorkers <= 0 {
		cfg.MaxWorkers = 16
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	if cfg.ScaleDownIdle <= 0 {
		cfg.ScaleDownIdle = 10 * time.Second
	}
	if cfg.ScaleUpThreshold <= 0 {
		cfg.ScaleUpThreshold = 0.25
	}

	registry := worker.NewRegistry()

	disp := dispatcher.New(cfg.Storage, nil, cfg.BatchSize, cfg.LeaseTTL)

	pool := worker.NewPool(registry, cfg.Storage, worker.Config{
		MinWorkers:       cfg.MinWorkers,
		MaxWorkers:       cfg.MaxWorkers,
		LeaseTTL:         cfg.LeaseTTL,
		ScaleDownIdle:    cfg.ScaleDownIdle,
		ScaleUpThreshold: cfg.ScaleUpThreshold,
		OnRetry:          func(_ time.Time) { disp.Signal() },
		Logger:           cfg.Logger,
	})

	disp.SetJobChan(pool.JobChan())

	sched := scheduler.New(cfg.Storage, func() { disp.Signal() })
	sched.SetMaxAttempts(cfg.MaxRetries)
	sched.SetCatchUpBatch(cfg.CatchUpBatch)
	sched.SetLogger(cfg.Logger)
	sched.SetWindow(cfg.ScheduleWindow, cfg.ScheduleWindowLimit)
	sched.SetFireBatch(cfg.FireBatch, cfg.ClaimConcurrency)

	instanceID, _ := domain.New()

	q := &queue{
		instanceID: instanceID.String(),
		storage:    cfg.Storage,
		scheduler:  sched,
		dispatcher: disp,
		pool:       pool,
		registry:   registry,
		cfg:        cfg,
		done:       make(chan struct{}),
	}
	sched.SetDirect(func(name domain.QueueName) scheduler.DirectFunc {
		if w, ok := q.direct.Load(name); ok {
			return w.(DirectWorker)
		}
		return nil
	})
	return q
}

func (q *queue) Start(ctx context.Context) error {
	if q.isRunning.Load() {
		return fmt.Errorf("queue is already running")
	}

	ctx, cancel := context.WithCancel(ctx)
	q.stopFunc = cancel

	if err := q.refreshPausedQueues(ctx); err != nil {
		cancel()
		return err
	}

	recovered, err := q.storage.RecoverOrphaned(ctx, time.Now())
	if err != nil {
		cancel()
		return fmt.Errorf("recover orphans: %w", err)
	}
	if recovered > 0 {
		q.dispatcher.Signal()
	}

	if q.cfg.SyncInterval > 0 {
		if err := q.joinCluster(ctx); err != nil {
			cancel()
			return err
		}
	}

	if err := q.scheduler.Load(ctx); err != nil {
		cancel()
		return fmt.Errorf("load schedules: %w", err)
	}

	if err := q.pool.Start(ctx); err != nil {
		cancel()
		return fmt.Errorf("start pool: %w", err)
	}

	q.wg.Go(func() {
		if err := q.dispatcher.Run(ctx); err != nil && err != context.Canceled {
			q.cfg.Logger.Error(err, logger.Fields{"component": "dispatcher"})
		}
	})

	q.wg.Go(func() {
		if err := q.scheduler.Run(ctx); err != nil && err != context.Canceled {
			q.cfg.Logger.Error(err, logger.Fields{"component": "scheduler"})
		}
	})

	if q.cfg.SyncInterval > 0 {
		q.wg.Go(func() {
			q.syncLoop(ctx)
		})
	}

	if q.cfg.HistoryTTL > 0 {
		cluster.Every(ctx, &q.wg, cluster.PurgeInterval(q.cfg.HistoryTTL), func() {
			n, err := cluster.Purge(ctx, q.storage, q.cfg.HistoryTTL)
			if n > 0 {
				q.cfg.Logger.Info("history purged", logger.Fields{"component": "purge", "deleted": n})
			}
			if err != nil {
				q.cfg.Logger.Error(err, logger.Fields{"component": "purge"})
			}
		})
	}

	q.isRunning.Store(true)
	close(q.done)
	return nil
}

// syncLoop keeps an instance in step with others sharing the
// storage. Claims stay correct without it; it only ensures
// this instance learns about work it was not signalled for.
func (q *queue) syncLoop(ctx context.Context) {
	ticker := time.NewTicker(q.cfg.SyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if err := q.joinCluster(ctx); err != nil {
			q.cfg.Logger.Error(err, logger.Fields{"component": "sync"})
		}
		q.scheduler.Resync()

		if err := q.refreshPausedQueues(ctx); err != nil {
			q.cfg.Logger.Error(err, logger.Fields{"component": "sync"})
		}

		if _, err := q.storage.RecoverOrphaned(ctx, time.Now()); err != nil {
			q.cfg.Logger.Error(fmt.Errorf("recover orphaned jobs: %w", err), logger.Fields{"component": "sync"})
		}

		// Jobs submitted or recovered elsewhere do not signal
		// this dispatcher.
		q.dispatcher.Signal()
	}
}

func (q *queue) membership() cluster.Membership {
	return cluster.Membership{Store: q.storage, Scheduler: q.scheduler, InstanceID: q.instanceID, Interval: q.cfg.SyncInterval}
}

// joinCluster renews this instance's membership and takes its
// share of the schedule shards (see cluster.Membership.Join).
func (q *queue) joinCluster(ctx context.Context) error {
	j, err := q.membership().Join(ctx)
	if err != nil {
		return err
	}

	if j.Changed {
		q.cfg.Logger.Info("shards rebalanced", logger.Fields{
			"component": "cluster", "instance": q.instanceID, "members": j.Members, "shards": j.Shards,
		})
	}
	return nil
}

func (q *queue) Stop(ctx context.Context) error {
	if !q.isRunning.Load() {
		return fmt.Errorf("queue is not running")
	}

	q.isRunning.Store(false)

	if err := q.pool.Stop(ctx); err != nil {
		return fmt.Errorf("stop pool: %w", err)
	}

	// The scheduler finishes the batch it is firing, within its
	// drain timeout; ctx bounds the wait.
	q.stopFunc()
	done := make(chan struct{})
	go func() {
		q.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return fmt.Errorf("stop: %w", ctx.Err())
	}

	if q.cfg.SyncInterval > 0 {
		// Leave at once so the others take over its shards on
		// their next sync, instead of after the heartbeat TTL.
		if err := q.membership().Leave(ctx); err != nil {
			q.cfg.Logger.Error(err)
		}
	}

	if err := q.storage.Close(); err != nil {
		return fmt.Errorf("close storage: %w", err)
	}

	return nil
}

func (q *queue) Stats(ctx context.Context) (StatsSnapshot, error) {
	s, err := q.storage.Stats(ctx)
	if err != nil {
		return StatsSnapshot{}, err
	}

	sched := q.scheduler.Stats()
	return StatsSnapshot{
		ReadyCount:      s.ReadyCount,
		ScheduledCount:  s.ScheduledCount,
		DLQCount:        s.DLQCount,
		ActiveWorkers:   q.pool.ActiveWorkers(),
		SchedulesLoaded: sched.Loaded,
		CatchUpBacklog:  sched.Backlog,
		OwnedShards:     sched.Shards,

		OccurrencesClaimed:   sched.Claimed,
		ClaimsLost:           sched.Lost,
		OccurrencesDelivered: sched.Delivered,
		OccurrencesOutboxed:  sched.Outboxed,

		AcksFailed: q.pool.AcksFailed(),
	}, nil
}

var _ Queue = (*queue)(nil)

// StatsSnapshot contains a point-in-time view of queue metrics.
type StatsSnapshot struct {
	ReadyCount     map[QueueName]int64
	ScheduledCount int64
	DLQCount       int64
	ActiveWorkers  uint64

	// Scheduler state of this instance: schedules held in the
	// time window, catch-up schedules still behind, and shards
	// owned among the instances sharing the storage.
	SchedulesLoaded int
	CatchUpBacklog  int
	OwnedShards     int

	// Cumulative scheduler counts of this instance: occurrences
	// claimed, claims another instance won, occurrences
	// delivered directly, and occurrences stored as jobs after
	// a direct delivery failed (see Consumer.HandleDirect).
	OccurrencesClaimed   int64
	ClaimsLost           int64
	OccurrencesDelivered int64
	OccurrencesOutboxed  int64

	// AcksFailed counts the jobs this instance completed whose
	// acknowledgement failed (the store was unreachable): they
	// run again once their leases expire. Cumulative; above 0,
	// handlers see repeats.
	AcksFailed int64
}
