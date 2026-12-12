package hydra

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"time"

	"github.com/zsweiter/hydra/internal/mergepatch"
	"github.com/zsweiter/hydra/internal/scheduler"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

// DataOp is how a data change computes the new data of a
// schedule.
type DataOp int

const (
	// DataPut replaces the data with DataChange.Data.
	DataPut DataOp = iota
	// DataPatch merges DataChange.Data into the data as a JSON
	// Merge Patch (RFC 7386); both must be JSON.
	DataPatch
	// DataRollback restores the data of a former revision,
	// DataChange.Revision.
	DataRollback
)

// String returns put, patch or rollback, as the bridge's
// actions are named.
func (o DataOp) String() string {
	switch o {
	case DataPut:
		return "put"
	case DataPatch:
		return "patch"
	case DataRollback:
		return "rollback"
	}
	return "DataOp(" + strconv.Itoa(int(o)) + ")"
}

// DataApply is when a data change reaches the schedule's jobs.
type DataApply int

const (
	// ApplyNext: occurrences generated from now on carry the
	// new data; jobs already generated keep theirs.
	ApplyNext DataApply = iota
	// ApplyInstant: the jobs already generated carry the new
	// data too. Those no worker has taken (waiting to run or to
	// be retried) are rewritten at once. Those running are
	// interrupted: their context is cancelled with cause
	// ErrJobDataChanged, and when their handler returns an error
	// they run again with the new data, without counting an
	// attempt. A handler that ignores its context and succeeds
	// completes with the data it had.
	//
	// Interrupting is not instant everywhere: jobs running on
	// this instance stop at once, those on other instances at
	// their next lease extension, up to LeaseTTL/3 later. Until
	// then, and until it runs again, a job interrupted still
	// shows the data it runs with.
	//
	// It needs a store implementing storage.PendingJobDataUpdater
	// and storage.RunningJobInterrupter (all of hydra's implement
	// both); ChangeScheduleData fails otherwise.
	ApplyInstant
)

// String returns next or instant.
func (a DataApply) String() string {
	switch a {
	case ApplyNext:
		return "next"
	case ApplyInstant:
		return "instant"
	}
	return "DataApply(" + strconv.Itoa(int(a)) + ")"
}

// DataChange changes the data of a schedule, and nothing else:
// its rule, progress and state stay as they are. Each change
// makes a new revision and archives the current one, so it can
// be rolled back.
type DataChange struct {
	Op DataOp
	// Data is the new data (DataPut) or the merge patch
	// (DataPatch).
	Data []byte
	// Revision is the revision whose data DataRollback restores;
	// 0 restores the one before the current.
	Revision int
	Apply    DataApply
	// Version orders the change with the other writes of the
	// schedule, as JobSchedule.Version does. A schedule saved
	// with a Version only takes changes with a greater one.
	Version int64
}

// DataChangeResult is what a data change did.
type DataChangeResult struct {
	// Revision is the schedule's revision after the change;
	// unchanged when the data was already the one asked for.
	Revision int
	// Rewritten is how many pending jobs ApplyInstant
	// rewrote.
	Rewritten int
	// Interrupted is how many running jobs ApplyInstant told to
	// stop and run again with the new data. Those on this
	// instance stop at once; those on others at their next lease
	// extension, and one that completes first stays completed,
	// counted here anyway.
	Interrupted int
}

// ErrJobDataChanged is the cause (context.Cause) of the
// cancellation of a job's context when its data changed while
// it ran (ApplyInstant). A handler returning an error then is
// run again with the new data, without counting an attempt.
var ErrJobDataChanged = storage.ErrInterrupted

// Schedule metadata keys of revisions. A schedule's Metadata is
// copied into its jobs, so a job tells which revision made it.
const (
	// MetadataRevision is the schedule's revision: 1 until its
	// data changes.
	MetadataRevision = "hydra.revision"
	// MetadataPrevious is the ID of the archived revision the
	// current one replaced.
	MetadataPrevious = "hydra.previous"
	// MetadataDataAction is the last data change: put, patch or
	// rollback.
	MetadataDataAction = "hydra.data_action"
	// MetadataRestored is the revision a rollback restored.
	MetadataRestored = "hydra.restored"
	// MetadataSupersededAt is when an archived revision was
	// replaced.
	MetadataSupersededAt = "hydra.superseded_at"
)

var (
	// ErrScheduleNotFound reports a schedule that does not
	// exist in the queue.
	ErrScheduleNotFound = storage.ErrScheduleNotFound
	// ErrScheduleEnded reports a schedule that will not run
	// again: finished, cancelled or archived.
	ErrScheduleEnded = errors.New("schedule ended")
	// ErrRevisionNotFound reports a rollback to a revision not
	// kept: never made, or purged with the history.
	ErrRevisionNotFound = errors.New("revision not found")
	// ErrVersionRequired reports a change without Version to a
	// schedule saved with one.
	ErrVersionRequired = errors.New("the schedule is versioned: set DataChange.Version")
)

// Revision returns a schedule's revision (1 until its data
// changes).
func Revision(sch *JobSchedule) int {
	n, err := strconv.Atoi(sch.Metadata[MetadataRevision])
	if err != nil || n < 1 {
		return 1
	}
	return n
}

// RevisionID returns the ID revision of a schedule is archived
// under.
func RevisionID(scheduleID string, revision int) string {
	return scheduleID + "#" + strconv.Itoa(revision)
}

// ChangeScheduleData changes the data of a schedule (see
// DataChange). Changes made on one instance apply in turn;
// across instances sharing the storage the last one written
// wins, unless they carry Versions.
//
// An occurrence being generated at the very moment of the
// change may still carry the previous data.
func (q *queue) ChangeScheduleData(ctx context.Context, queueName QueueName, scheduleID string, change DataChange) (DataChangeResult, error) {
	if !q.isRunning.Load() {
		return DataChangeResult{}, fmt.Errorf("queue is not running")
	}

	updater, canRewrite := q.storage.(storage.PendingJobDataUpdater)
	interrupter, canInterrupt := q.storage.(storage.RunningJobInterrupter)
	if change.Apply == ApplyInstant && (!canRewrite || !canInterrupt) {
		return DataChangeResult{}, errors.New("change schedule data: ApplyInstant needs a store implementing storage.PendingJobDataUpdater and storage.RunningJobInterrupter")
	}

	q.dataMu.Lock()
	defer q.dataMu.Unlock()

	cur, err := q.storage.LoadSchedule(ctx, scheduleID)
	if err != nil || cur == nil || cur.Queue != queueName {
		return DataChangeResult{}, fmt.Errorf("change schedule data: %w: %s", ErrScheduleNotFound, scheduleID)
	}

	if cur.Status != ScheduleActive && cur.Status != SchedulePaused {
		return DataChangeResult{}, fmt.Errorf("change schedule data: %w: %s is %s", ErrScheduleEnded, scheduleID, cur.Status)
	}

	if cur.Version > 0 {
		if change.Version == 0 {
			return DataChangeResult{}, fmt.Errorf("change schedule data: %w", ErrVersionRequired)
		}
		if change.Version <= cur.Version {
			return DataChangeResult{}, ErrStaleVersion
		}
	}

	data, restored, err := q.newData(ctx, cur, change)
	if err != nil {
		return DataChangeResult{}, fmt.Errorf("change schedule data: %w", err)
	}

	revision := Revision(cur)
	if !bytes.Equal(data, cur.Data) {
		now := time.Now().UTC()
		old := *cur
		old.ID = RevisionID(cur.ID, revision)
		old.Status = ScheduleArchived
		old.NextRunAt = nil
		old.Version = 0
		// A revision is history, not a member of the group: the
		// group counts and changes schedules.
		old.Group = ""
		old.Metadata = maps.Clone(cur.Metadata)
		if old.Metadata == nil {
			old.Metadata = map[string]string{}
		}

		old.Metadata[MetadataSupersededAt] = now.Format(time.RFC3339Nano)

		revision++
		next := *cur
		next.Data = data
		next.Version = change.Version
		next.Metadata = maps.Clone(cur.Metadata)
		if next.Metadata == nil {
			next.Metadata = map[string]string{}
		}

		next.Metadata[MetadataRevision] = strconv.Itoa(revision)
		next.Metadata[MetadataPrevious] = old.ID
		next.Metadata[MetadataDataAction] = [...]string{"put", "patch", "rollback"}[change.Op]
		delete(next.Metadata, MetadataRestored)
		if change.Op == DataRollback {
			next.Metadata[MetadataRestored] = strconv.Itoa(restored)
		}

		errs, err := q.storage.SaveSchedules(ctx, []*JobSchedule{&old, &next})
		if err != nil {
			return DataChangeResult{}, fmt.Errorf("change schedule data: %w", err)
		}
		if errs[1] != nil {
			return DataChangeResult{}, errs[1]
		}

		q.scheduler.Notify(scheduler.EventFor(&next))
	}

	res := DataChangeResult{Revision: revision}
	if change.Apply == ApplyInstant {
		// Also when the data was already the one asked for: a
		// change saved without ApplyInstant may be applied now.
		if res.Rewritten, err = updater.UpdatePendingJobData(ctx, scheduleID, data); err != nil {
			return res, fmt.Errorf("change schedule data: saved, but rewriting its pending jobs failed: %w", err)
		}
		// After the pending ones: a job claimed in between has
		// the new data already, and is left running.
		ids, err := interrupter.InterruptRunningJobs(ctx, scheduleID, data)
		if err != nil {
			return res, fmt.Errorf("change schedule data: saved, but interrupting its running jobs failed: %w", err)
		}

		q.pool.Interrupt(ids)
		res.Interrupted = len(ids)
	}

	q.cfg.Logger.Info("schedule data changed", logger.Fields{
		"component": "schedules", "queue": string(queueName), "schedule": scheduleID,
		"op": change.Op.String(), "apply": change.Apply.String(), "revision": res.Revision,
		"rewritten": res.Rewritten, "interrupted": res.Interrupted,
	})
	return res, nil
}

// newData computes the data a change leaves, and for a
// rollback the revision restored.
func (q *queue) newData(ctx context.Context, cur *JobSchedule, change DataChange) ([]byte, int, error) {
	switch change.Op {
	case DataPut:
		return bytes.Clone(change.Data), 0, nil

	case DataPatch:
		data, err := mergepatch.Apply(cur.Data, change.Data)
		return data, 0, err

	case DataRollback:
		to := change.Revision
		if to == 0 {
			to = Revision(cur) - 1
		}
		if to < 1 || to >= Revision(cur) {
			return nil, 0, fmt.Errorf("%w: %d, the current is %d", ErrRevisionNotFound, to, Revision(cur))
		}
		old, err := q.storage.LoadSchedule(ctx, RevisionID(cur.ID, to))
		if err != nil || old == nil || old.Status != ScheduleArchived {
			return nil, 0, fmt.Errorf("%w: %s (purged after the history retention?)", ErrRevisionNotFound, RevisionID(cur.ID, to))
		}
		return old.Data, to, nil

	default:
		return nil, 0, fmt.Errorf("unknown DataOp %d", change.Op)
	}
}
