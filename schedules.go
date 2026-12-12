package hydra

import (
	"context"
	"errors"
	"fmt"

	"time"

	"github.com/zsweiter/hydra/domain"

	"github.com/zsweiter/hydra/internal/rule"
	"github.com/zsweiter/hydra/internal/scheduler"

	"github.com/zsweiter/hydra/storage"
)

func (q *queue) UpsertSchedule(ctx context.Context, queueName QueueName, schedule JobSchedule) error {
	if !q.isRunning.Load() {
		return fmt.Errorf("queue is not running")
	}

	if err := ValidateGroup(schedule.Group); err != nil {
		return err
	}

	schedule.Queue = queueName
	if schedule.ID == "" {
		id, err := domain.New()
		if err != nil {
			return fmt.Errorf("generate id: %w", err)
		}
		schedule.ID = id.String()
	}

	// A cancelled schedule is a tombstone: it has no rule to
	// run, only a Version that older upserts cannot beat. An
	// archived one is history.
	if schedule.Status != ScheduleCancelled && schedule.Status != ScheduleArchived {
		if err := q.prepareSchedule(ctx, &schedule); err != nil {
			return err
		}
	}

	if err := q.storage.SaveSchedule(ctx, &schedule); err != nil {
		if errors.Is(err, storage.ErrStaleVersion) {
			return err
		}
		return fmt.Errorf("persist schedule: %w", err)
	}

	q.scheduler.Notify(scheduler.EventFor(&schedule))

	return nil
}

// prepareSchedule validates the rule and sets the schedule's
// progress before it is saved (see scheduler.Prepare).
func (q *queue) prepareSchedule(ctx context.Context, schedule *JobSchedule) error {
	normalized, err := rule.NormalizeZone(schedule.Rule)
	if err != nil {
		return err
	}
	schedule.Rule = normalized

	prev, err := q.storage.LoadSchedule(ctx, schedule.ID)
	if err != nil {
		prev = nil
	}

	return rule.Prepare(schedule, prev, time.Now())
}

// CancelSchedule cancels a schedule. The record is kept with
// status ScheduleCancelled as history; jobs already generated
// are unaffected.
func (q *queue) CancelSchedule(ctx context.Context, queueName QueueName, scheduleID string) error {
	if !q.isRunning.Load() {
		return fmt.Errorf("queue is not running")
	}

	if err := q.storage.UpdateScheduleStatus(ctx, scheduleID, ScheduleCancelled); err != nil {
		return fmt.Errorf("cancel schedule: %w", err)
	}

	q.scheduler.Notify(scheduler.Event{
		Type:       scheduler.EventScheduleRemoved,
		ScheduleID: scheduleID,
	})

	return nil
}

func (q *queue) RemoveSchedule(ctx context.Context, queueName QueueName, scheduleID string) error {
	if err := q.storage.RemoveSchedule(ctx, scheduleID); err != nil {
		return fmt.Errorf("remove schedule: %w", err)
	}

	q.scheduler.Notify(scheduler.Event{
		Type:       scheduler.EventScheduleRemoved,
		ScheduleID: scheduleID,
	})
	return nil
}

func (q *queue) PauseSchedule(ctx context.Context, queueName QueueName, scheduleID string) error {
	if !q.isRunning.Load() {
		return fmt.Errorf("queue is not running")
	}

	if err := q.storage.UpdateScheduleStatus(ctx, scheduleID, SchedulePaused); err != nil {
		return fmt.Errorf("pause schedule: %w", err)
	}

	q.scheduler.Notify(scheduler.Event{
		Type:       scheduler.EventSchedulePaused,
		ScheduleID: scheduleID,
	})
	q.scheduler.Signal()

	return nil
}

// ResumeSchedule reactivates a paused schedule from its next
// occurrence after now: occurrences due while it was paused
// are skipped, whatever its misfire policy.
func (q *queue) ResumeSchedule(ctx context.Context, queueName QueueName, scheduleID string) error {
	if !q.isRunning.Load() {
		return fmt.Errorf("queue is not running")
	}

	sch, err := q.storage.LoadSchedule(ctx, scheduleID)
	if err != nil {
		return fmt.Errorf("resume schedule: %w", err)
	}
	if sch.Status != SchedulePaused {
		return nil
	}

	// Resumed on its own: no longer waiting for its group.
	delete(sch.Metadata, MetadataPausedByGroup)
	if err := ResumeFrom(sch, time.Now()); err != nil {
		return fmt.Errorf("resume schedule: %w", err)
	}
	if err := q.storage.SaveSchedule(ctx, sch); err != nil {
		return fmt.Errorf("resume schedule: %w", err)
	}

	event := scheduler.EventFor(sch)
	if event.Type == scheduler.EventScheduleAdded {
		event.Type = scheduler.EventScheduleResumed
	}

	q.scheduler.Notify(event)
	q.scheduler.Signal()

	return nil
}

// ResumeFrom makes sch active again from its first occurrence
// after now, or finished when it has none left.
func ResumeFrom(sch *JobSchedule, now time.Time) error {
	return rule.Resume(sch, now)
}

func (q *queue) GetSchedule(ctx context.Context, scheduleID string) (*JobSchedule, error) {
	return q.storage.LoadSchedule(ctx, scheduleID)
}

func (q *queue) ListSchedules(ctx context.Context, query ScheduleQuery) ([]*JobSchedule, error) {
	return q.storage.ListSchedules(ctx, query)
}
