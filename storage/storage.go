package storage

import (
	"context"
	"errors"
	"time"

	"github.com/zsweiter/hydra/domain"
)

// ErrStaleVersion is returned by SaveSchedule when the stored
// schedule has a Version greater than or equal to the one
// being saved.
var ErrStaleVersion = errors.New("stale schedule version")

// ErrScheduleNotFound is returned, wrapped, by LoadSchedule for
// a schedule that is not stored.
var ErrScheduleNotFound = errors.New("schedule not found")

// ErrJobNotFound and ErrJobNotRemovable are returned, wrapped, by
// RemoveJob.
var (
	ErrJobNotFound     = errors.New("job not found")
	ErrJobNotRemovable = errors.New("job processing or completed")
)

// ScheduleQuery selects schedules for listing, newest update
// first. Empty Statuses, Queue and Group match all.
type ScheduleQuery struct {
	Statuses []domain.ScheduleStatus
	Queue    domain.QueueName
	Group    string
	Limit    int
	Offset   int
}

// JobQuery selects jobs for listing, newest update first: the
// jobs of a schedule (e.g. the history of its occurrences), of
// a group, or of both when both are set. One of ScheduleID and
// Group is required. Empty Statuses match all; a zero Before
// means now.
type JobQuery struct {
	ScheduleID string
	Group      string
	Statuses   []domain.JobStatus
	Before     time.Time
	Limit      int
}

// MemberQuery pages through the schedules of a group, in ID
// order: the IDs after After, up to Limit (all when <= 0).
// Empty Statuses match all. The empty group, which ungrouped
// schedules have, has no members: it is not a group.
type MemberQuery struct {
	Group    string
	Statuses []domain.ScheduleStatus
	After    string
	Limit    int
}

// DueQuery selects the active schedules due up to Before,
// earliest NextRunAt first (unset first). Nil Shards match all
// shards (see domain.ScheduleShard).
type DueQuery struct {
	Before time.Time
	Shards []int
	Limit  int

	// After, when set, keeps only schedules due strictly after
	// it, leaving out unset NextRunAt: the scheduler extends its
	// window without reloading what it already holds.
	After time.Time

	// ChangedSince, when set, keeps only schedules saved after
	// it (UpdatedAt > ChangedSince). Instances sharing a storage
	// use it to pick up what others changed without reloading
	// their whole window.
	ChangedSince time.Time
}

// Claim is one occurrence claimed by ClaimOccurrences.
type Claim struct {
	ScheduleID string

	// Expected is the NextRunAt the claim must find stored, and
	// Next the one it stores (zero when the schedule ends).
	Expected time.Time
	Next     time.Time

	// Generated is how many occurrences the claim accounts for
	// towards MaxJobs. It may exceed len(Jobs): occurrences
	// delivered directly (see hydra.Queue.HandleDirect) are
	// claimed without storing a job.
	Generated int

	// Jobs are stored with the claim, atomically.
	Jobs []*domain.Job
}

// ClaimOne claims a single occurrence through ClaimOccurrences.
func ClaimOne(ctx context.Context, s ScheduleStore, scheduleID string, expected, next time.Time, jobs []*domain.Job) (bool, error) {
	ok, err := s.ClaimOccurrences(ctx, []Claim{{
		ScheduleID: scheduleID,
		Expected:   expected,
		Next:       next,
		Generated:  len(jobs),
		Jobs:       jobs,
	}})
	if err != nil {
		return false, err
	}

	return ok[0], nil
}

// LeasedJob represents a job that has been claimed
// by a worker with a lease.
type LeasedJob struct {
	Job *domain.Job
}

// FailAction indicates what action was taken after
// a job execution failure (either retry or dead-letter).
type FailAction int

const (
	FailActionRetry FailAction = iota
	FailActionDeadLetter
)

// FailResult contains the outcome of a failed job execution.
type FailResult struct {
	Action    FailAction
	NextRunAt time.Time
}

// DeadLetter holds a permanently failed job record.
type DeadLetter struct {
	ID       string
	Queue    domain.QueueName
	Payload  []byte
	Error    string
	FailedAt time.Time
	Attempts int
}

// Stats contains key metrics about the storage state.
type Stats struct {
	ReadyCount     map[domain.QueueName]int64
	ScheduledCount int64
	DLQCount       int64
	LeaseCount     int64
}

// ScheduleStore is what the scheduler needs: schedules, their
// occurrence claims, history and the membership of instances
// sharing the storage. hydra-scheduler uses only this.
//
// Implementations must be safe for concurrent use.
type ScheduleStore interface {
	// SaveSchedule persists a job schedule (create or update).
	//
	// When schedule.Version is non-zero and the stored schedule
	// has a Version greater than or equal to it, nothing is
	// written and ErrStaleVersion is returned.
	SaveSchedule(ctx context.Context, schedule *domain.JobSchedule) error

	// SaveSchedules persists several schedules in one round
	// trip, each with the semantics of SaveSchedule, and returns
	// one error per schedule (nil, or ErrStaleVersion). The
	// returned error reports a failure of the whole call;
	// schedules are not saved all or nothing.
	SaveSchedules(ctx context.Context, schedules []*domain.JobSchedule) ([]error, error)

	// RemoveSchedule removes a job schedule permanently.
	// Already-created jobs are unaffected.
	RemoveSchedule(ctx context.Context, scheduleID string) error

	// LoadDueSchedules returns the active schedules matching q,
	// without Data and Metadata: the scheduler keeps a time
	// window of schedules in memory and loads their payload only
	// when they fire (LoadSchedules). Implementations index
	// active schedules by NextRunAt and shard.
	LoadDueSchedules(ctx context.Context, q DueQuery) ([]*domain.JobSchedule, error)

	// LoadSchedules returns the schedules with the given IDs,
	// in one round trip. Missing IDs are left out.
	LoadSchedules(ctx context.Context, ids []string) ([]*domain.JobSchedule, error)

	// LoadSchedule returns a single schedule by ID.
	LoadSchedule(ctx context.Context, scheduleID string) (*domain.JobSchedule, error)

	// UpdateScheduleStatus changes a schedule's status.
	UpdateScheduleStatus(ctx context.Context, scheduleID string, status domain.ScheduleStatus) error

	// ClaimOccurrences claims occurrences of active schedules.
	// Each claim is atomic on its own: it moves NextRunAt from
	// Expected to Next, sets LastRunAt, adds Generated to
	// GeneratedJobs and persists Jobs. A zero Next, or reaching
	// MaxJobs, marks the schedule finished. Claims are batched
	// to save round trips, not applied all or nothing.
	//
	// A claim reports false, changing nothing, when its schedule
	// is no longer active or NextRunAt is no longer Expected:
	// another instance sharing the storage claimed the
	// occurrence first. An unset NextRunAt is claimable.
	// Implementations compare times at the precision they
	// persist them with.
	ClaimOccurrences(ctx context.Context, claims []Claim) ([]bool, error)

	// ListSchedules returns schedules matching q, including
	// finished and cancelled ones kept as history.
	// Implementations index by status so history does not
	// slow down LoadDueSchedules.
	ListSchedules(ctx context.Context, q ScheduleQuery) ([]*domain.JobSchedule, error)

	// GroupMembers returns the IDs of the schedules of a group
	// matching q, in ID order, so a caller changing them page
	// by page does not skip or repeat any. Implementations index
	// schedules by group.
	GroupMembers(ctx context.Context, q MemberQuery) ([]string, error)

	// GroupScheduleCounts returns how many schedules of a group
	// there are by status, archived revisions included. Statuses
	// without schedules are left out; the empty group has none.
	GroupScheduleCounts(ctx context.Context, group string) (map[domain.ScheduleStatus]int64, error)

	// PurgeHistory deletes up to limit completed jobs and up to
	// limit finished, cancelled or archived schedules last
	// updated before the given time, and returns how many it
	// deleted. Callers repeat it while it returns limit or more.
	// Dead letters are kept until requeued.
	PurgeHistory(ctx context.Context, before time.Time, limit int) (int, error)

	// Heartbeat records instanceID as alive until now+ttl, or
	// removes it when ttl <= 0, and returns the IDs of all live
	// instances sorted. Instances use it to split the shards.
	Heartbeat(ctx context.Context, instanceID string, ttl time.Duration) ([]string, error)

	// Close releases any resources held by the storage.
	Close() error
}

// JobStore is what the job queue needs: jobs, their leases,
// retries and dead letters, and queue pauses.
//
// Implementations must be safe for concurrent use.
type JobStore interface {
	// SaveJob persists a job. If RunAt <= now the job
	// is immediately available for claiming; otherwise
	// it is scheduled for future promotion.
	SaveJob(ctx context.Context, job *domain.Job) error

	// RemoveJob deletes a pending or scheduled job of queue by
	// ID. It returns ErrJobNotFound, wrapped, for a job not
	// stored in queue, and ErrJobNotRemovable for one processing
	// or completed.
	RemoveJob(ctx context.Context, queue domain.QueueName, jobID string) error

	// ClaimJobs claims up to n pending jobs for the given
	// queue, assigning them a lease with the specified TTL.
	//
	// Returns the claimed jobs or an empty slice if no
	// pending jobs are available.
	ClaimJobs(ctx context.Context, queue domain.QueueName, workerID string, n int, ttl time.Duration) ([]LeasedJob, error)

	// AckJobs marks jobs as completed and releases their
	// leases, in one round trip. Completed jobs are kept as
	// history (see ListJobs) until PurgeHistory removes them.
	AckJobs(ctx context.Context, jobIDs []string) error

	// ExtendLease pushes the lease of a job being processed to
	// now+ttl, so long-running jobs are not recovered as
	// orphans while still running.
	ExtendLease(ctx context.Context, jobID string, ttl time.Duration) error

	// FailJob handles a job execution failure.
	//
	// If the job is retryable, it calculates the backoff
	// delay and reschedules the job. If max attempts have
	// been exceeded, the job moves to the dead-letter queue.
	FailJob(ctx context.Context, job *domain.Job, failErr error) (FailResult, error)

	// ReadyQueues returns a list of queue names that have
	// at least one ready (pending) job.
	ReadyQueues(ctx context.Context) ([]domain.QueueName, error)

	// PromoteScheduled moves due scheduled jobs (those
	// whose RunAt <= now) into the ready queue, up to the
	// specified limit.
	//
	// Returns the number of jobs promoted.
	PromoteScheduled(ctx context.Context, now time.Time, limit int) (int, error)

	// RecoverOrphaned finds jobs whose leases have expired
	// and returns them to the pending state (ready queue).
	//
	// Returns the number of jobs recovered.
	RecoverOrphaned(ctx context.Context, before time.Time) (int, error)

	// ListJobs returns the jobs matching q.
	ListJobs(ctx context.Context, q JobQuery) ([]*domain.Job, error)

	// GroupJobCounts returns how many jobs of a group there are
	// by status: pending (waiting to run, retries included),
	// processing, completed or dead-lettered. Statuses without
	// jobs are left out; purged jobs are no longer counted. The
	// empty group has none.
	GroupJobCounts(ctx context.Context, group string) (map[domain.JobStatus]int64, error)

	// SetQueuePaused persists whether a queue is paused, so
	// every instance sharing the storage honours it.
	SetQueuePaused(ctx context.Context, queue domain.QueueName, paused bool) error

	// PausedQueues returns the queues currently paused.
	PausedQueues(ctx context.Context) ([]domain.QueueName, error)

	// ListDLQ returns dead-letter entries, optionally
	// filtered by queue.
	ListDLQ(ctx context.Context, queue domain.QueueName) ([]DeadLetter, error)

	// RequeueDLQ moves a dead-letter entry back to the
	// ready queue for reprocessing.
	RequeueDLQ(ctx context.Context, jobID string) error

	// NextScheduledAt returns the RunAt of the earliest
	// due scheduled job. Returns zero time if no scheduled
	// jobs exist.
	NextScheduledAt(ctx context.Context) (time.Time, error)

	// Stats returns key metrics about the storage state.
	Stats(ctx context.Context) (Stats, error)
}

// Storage is the system of record for hydra: the scheduler's
// schedules and the queue's jobs. All runtime state can be
// reconstructed from it. Implementations may leverage
// backend-specific features (e.g. SELECT FOR UPDATE SKIP LOCKED
// in PostgreSQL, Lua scripts in Redis) to minimise round trips.
type Storage interface {
	ScheduleStore
	JobStore
}

// SaveOne saves a single schedule through SaveSchedules.
func SaveOne(ctx context.Context, s ScheduleStore, schedule *domain.JobSchedule) error {
	errs, err := s.SaveSchedules(ctx, []*domain.JobSchedule{schedule})
	if err != nil {
		return err
	}

	return errs[0]
}

// LightScheduleLoader is implemented by stores that can load
// schedules by ID without their Data and Metadata, as
// LoadDueSchedules does, in one round trip. Missing IDs are
// left out.
//
// The scheduler keeps the payload of recently fired schedule
// revisions in memory (keyed by ID, UpdatedAt and Version) and
// uses it to check a due schedule against storage without
// reading and decoding its payload again. Stores that do not
// implement it are always read in full with LoadSchedules.
type LightScheduleLoader interface {
	LoadSchedulesLight(ctx context.Context, ids []string) ([]*domain.JobSchedule, error)
}

// ScheduleBatchRemover is implemented by stores that can
// delete several schedules in one round trip. Missing IDs are
// ignored. Callers fall back to RemoveSchedule per ID.
type ScheduleBatchRemover interface {
	RemoveSchedules(ctx context.Context, ids []string) error
}

// RemoveSchedules deletes schedules in one round trip when s
// supports it, or one by one.
func RemoveSchedules(ctx context.Context, store ScheduleStore, ids []string) error {
	if len(ids) == 0 {
		return nil
	}

	if bd, ok := store.(ScheduleBatchRemover); ok {
		return bd.RemoveSchedules(ctx, ids)
	}

	for _, id := range ids {
		if err := store.RemoveSchedule(ctx, id); err != nil {
			return err
		}
	}

	return nil
}

// ClaimConcurrencyLimiter is implemented by stores that gain
// nothing from concurrent ClaimOccurrences calls, e.g. a single
// writer such as SQLite: concurrent claims only queue for it,
// and each pays its own commit. The scheduler splits a batch's
// claims over at most this many round trips.
type ClaimConcurrencyLimiter interface {
	MaxClaimConcurrency() int
}

// PendingJobDataUpdater is implemented by stores that can
// rewrite the data of the jobs a schedule generated that no
// worker has taken yet: pending, including those waiting to be
// retried, but not those being processed or ended. It returns
// how many it rewrote. The queue uses it to apply a data change
// of a schedule at once (hydra.ApplyInstant).
//
// A job claimed while the call runs keeps the data it was
// claimed with: implementations check its status and lease
// atomically with the write.
type PendingJobDataUpdater interface {
	UpdatePendingJobData(ctx context.Context, scheduleID string, data []byte) (int, error)
}

// ErrInterrupted is returned by ExtendLease, as is or wrapped,
// for a job whose data changed while it ran (see
// RunningJobInterrupter). The lease is still extended.
var ErrInterrupted = errors.New("job interrupted: its data changed while it ran")

// RunningJobInterrupter is implemented by stores that can give
// new data to the jobs a schedule generated while they are
// being processed. The queue uses it to stop them and run them
// again with that data (hydra.ApplyInstant).
//
// The lease of a job interrupted keeps the new data; its job
// record keeps the data it runs with, so reading the job shows
// that data until it runs again. Then:
//   - ExtendLease returns ErrInterrupted for it, so the worker
//     holding it learns at its next extension;
//   - AckJobs keeps the data recorded: a job that completed
//     anyway did so with it;
//   - every way back to pending (ReleaseJob, a FailJob retry,
//     RecoverOrphaned) moves the new data into the record, and
//     runs it;
//   - a dead letter keeps the data that failed.
//
// Whatever removes a lease drops the new data it kept.
type RunningJobInterrupter interface {
	// InterruptRunningJobs gives data to the jobs of scheduleID
	// being processed whose data differs, and returns their
	// IDs.
	InterruptRunningJobs(ctx context.Context, scheduleID string, data []byte) ([]string, error)

	// ReleaseJob puts a job being processed back as pending, due
	// now, and releases its lease, without counting an attempt.
	ReleaseJob(ctx context.Context, jobID string) error
}
