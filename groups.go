package hydra

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/rule"
	"github.com/zsweiter/hydra/internal/scheduler"
	"github.com/zsweiter/hydra/storage"
)

// MetadataPausedByGroup marks a schedule PauseGroup paused, so
// ResumeGroup resumes it and leaves alone the members paused
// one by one (PauseSchedule).
const MetadataPausedByGroup = "hydra.paused_by_group"

// ErrInvalidGroup is returned for a group name ValidateGroup
// rejects.
var ErrInvalidGroup = domain.ErrInvalidGroup

// ValidateGroup checks a group name: empty (no group), or at
// most 255 bytes of UTF-8 without whitespace or control
// characters.
func ValidateGroup(group string) error {
	return domain.ValidateGroup(group)
}

// MemberQuery pages through the schedule IDs of a group.
type MemberQuery = storage.MemberQuery

// GroupStats counts the schedules and jobs of a group by
// status. Statuses without any are left out.
type GroupStats struct {
	// Schedules includes the history: finished, cancelled and
	// archived ones, until purged (HistoryTTL).
	Schedules map[ScheduleStatus]int64

	// Jobs: pending (waiting to run, retries included),
	// processing, completed and dead-lettered. Completed jobs
	// are counted until purged (HistoryTTL).
	Jobs map[JobStatus]int64
}

// groupPage is how many members a group operation changes per
// round trip.
const groupPage = 500

// GroupStats counts the schedules and jobs of a group by status.
func (q *queue) GroupStats(ctx context.Context, group string) (GroupStats, error) {
	schedules, err := q.storage.GroupScheduleCounts(ctx, group)
	if err != nil {
		return GroupStats{}, fmt.Errorf("count schedules of group: %w", err)
	}

	jobs, err := q.storage.GroupJobCounts(ctx, group)
	if err != nil {
		return GroupStats{}, fmt.Errorf("count jobs of group: %w", err)
	}

	return GroupStats{Schedules: schedules, Jobs: jobs}, nil
}

// GroupMembers returns the IDs of the schedules of a group, in
// ID order.
func (q *queue) GroupMembers(ctx context.Context, query MemberQuery) ([]string, error) {
	return q.storage.GroupMembers(ctx, query)
}

// PauseGroup pauses the active schedules of a group.
func (q *queue) PauseGroup(ctx context.Context, group string) (int, error) {
	return q.changeGroup(ctx, group, []ScheduleStatus{ScheduleActive}, func(sch *JobSchedule, _ time.Time) (bool, error) {
		sch.Status = SchedulePaused
		if sch.Metadata == nil {
			sch.Metadata = map[string]string{}
		}

		sch.Metadata[MetadataPausedByGroup] = "true"
		return true, nil
	})
}

// ResumeGroup resumes the schedules of a group PauseGroup
// paused, from their next occurrence after now.
func (q *queue) ResumeGroup(ctx context.Context, group string) (int, error) {
	return q.changeGroup(ctx, group, []ScheduleStatus{SchedulePaused}, func(sch *JobSchedule, now time.Time) (bool, error) {
		if sch.Metadata[MetadataPausedByGroup] == "" {
			return false, nil
		}

		delete(sch.Metadata, MetadataPausedByGroup)
		return true, rule.Resume(sch, now)
	})
}

// CancelGroup cancels the schedules of a group, kept as history
// like CancelSchedule does.
func (q *queue) CancelGroup(ctx context.Context, group string) (int, error) {
	return q.changeGroup(ctx, group, []ScheduleStatus{ScheduleActive, SchedulePaused, ScheduleFinished}, func(sch *JobSchedule, _ time.Time) (bool, error) {
		sch.Status = ScheduleCancelled
		return true, nil
	})
}

// RemoveGroup deletes every schedule of a group for good, its
// history included. Jobs already generated are unaffected.
func (q *queue) RemoveGroup(ctx context.Context, group string) (int, error) {
	if err := q.checkGroupOp(group); err != nil {
		return 0, err
	}

	removed := 0
	for after := ""; ; {
		ids, err := q.storage.GroupMembers(ctx, MemberQuery{Group: group, After: after, Limit: groupPage})
		if err != nil {
			return removed, fmt.Errorf("remove group: %w", err)
		}
		if len(ids) == 0 {
			return removed, nil
		}

		if err := storage.RemoveSchedules(ctx, q.storage, ids); err != nil {
			return removed, fmt.Errorf("remove group: %w", err)
		}
		for _, id := range ids {
			q.scheduler.Notify(scheduler.Event{Type: scheduler.EventScheduleRemoved, ScheduleID: id})
		}

		removed += len(ids)
		after = ids[len(ids)-1]
	}
}

func (q *queue) checkGroupOp(group string) error {
	if !q.isRunning.Load() {
		return fmt.Errorf("queue is not running")
	}

	if group == "" {
		return fmt.Errorf("%w: a group is required", ErrInvalidGroup)
	}

	return ValidateGroup(group)
}

// changeGroup applies change to the members of a group in the
// given statuses, page by page, and returns how many it changed.
// change reports whether it changed the schedule.
//
// A member saved with a Version is left out, and reported in the
// error: its versions belong to the producer that orders its
// changes, so a write here would either be rejected as stale or
// make that producer's next change stale.
func (q *queue) changeGroup(ctx context.Context, group string, statuses []ScheduleStatus, change func(*JobSchedule, time.Time) (bool, error)) (int, error) {
	if err := q.checkGroupOp(group); err != nil {
		return 0, err
	}

	changed, versioned := 0, 0
	for after := ""; ; {
		ids, err := q.storage.GroupMembers(ctx, MemberQuery{Group: group, Statuses: statuses, After: after, Limit: groupPage})
		if err != nil {
			return changed, err
		}
		if len(ids) == 0 {
			break
		}
		after = ids[len(ids)-1]

		loaded, err := q.storage.LoadSchedules(ctx, ids)
		if err != nil {
			return changed, err
		}

		now := time.Now()
		var writes []*JobSchedule
		for _, sch := range loaded {
			// Changed since listed: left as it is now.
			if sch.Group != group || !slices.Contains(statuses, sch.Status) {
				continue
			}
			if sch.Version > 0 {
				versioned++
				continue
			}
			ok, err := change(sch, now)
			if err != nil {
				return changed, fmt.Errorf("schedule %s: %w", sch.ID, err)
			}
			if ok {
				writes = append(writes, sch)
			}
		}
		if len(writes) == 0 {
			continue
		}

		errs, err := q.storage.SaveSchedules(ctx, writes)
		if err != nil {
			return changed, err
		}
		for i, sch := range writes {
			if errs[i] != nil {
				continue
			}
			changed++
			event := scheduler.EventFor(sch)
			if event.Type == scheduler.EventScheduleAdded {
				event.Type = scheduler.EventScheduleResumed
			}
			q.scheduler.Notify(event)
		}
	}

	if versioned > 0 {
		return changed, fmt.Errorf("%d schedules saved with a Version left out: %w", versioned, ErrStaleVersion)
	}
	return changed, nil
}
