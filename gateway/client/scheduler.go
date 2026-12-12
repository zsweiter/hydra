package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net/url"
	"strconv"

	"github.com/zsweiter/hydra/contract"
)

// The scheduler's API, the embedded library's Producer and
// reads: every call names the queue. Changes go over the
// transport in use; reads need the gateway (over NATS they are
// ErrUnsupported).

// checkID refuses an id no route can name, so a schedule made
// over NATS can be read and changed over HTTP too.
func checkID(id string) error {
	if !pathSegment(id) {
		return invalidErr("id", fmt.Errorf("%q cannot be a path segment", id))
	}
	return nil
}

// pathSegment reports whether a route can carry s as one path
// segment: HTTP resolves "." and ".." away, and Go's ServeMux takes
// a segment that is an escaped "/" alone for a trailing slash.
func pathSegment(s string) bool {
	return s != "." && s != ".." && s != "/"
}

func schedulePath(queue QueueName, segs ...string) []string {
	return append([]string{"v1", "queues", queue, "schedules"}, segs...)
}

// groupPath is a group of queue in hydra-scheduler, whose groups
// are per queue, or with queue "" a group of an embedded queue,
// whose groups are global.
func groupPath(queue QueueName, group string, segs ...string) []string {
	p := []string{"v1", "groups", group}
	if queue != "" {
		p = []string{"v1", "queues", queue, "groups", group}
	}

	return append(p, segs...)
}

func (c *Scheduler) result(ctx context.Context, req request) (Result, error) {
	var r Result
	_, err := c.do(ctx, req, &r)
	return r, err
}

// UpsertSchedule creates the schedule, or replaces it in a new
// revision. hydra-scheduler answers EffectUnchanged to the same
// schedule again; an embedded queue replaces it each time.
func (c *Scheduler) UpsertSchedule(ctx context.Context, queue QueueName, schedule JobSchedule) (Result, error) {
	if schedule.ID == "" {
		return Result{}, invalidErr("id", errors.New("a schedule needs an ID"))
	}
	if err := checkID(schedule.ID); err != nil {
		return Result{}, err
	}

	if err := schedule.checkText(); err != nil {
		return Result{}, err
	}
	if c.transport == TransportNATS {
		return c.natsUpsert(ctx, queue, schedule)
	}

	w, err := schedule.wire()
	if err != nil {
		return Result{}, err
	}

	body, err := json.Marshal(w)
	if err != nil {
		return Result{}, fmt.Errorf("hydra client: encode: %w", err)
	}

	return c.result(ctx, request{method: "PUT", path: schedulePath(queue, schedule.ID), body: body, contentType: "application/json"})
}

// PauseSchedule stops the schedule firing until resumed.
func (c *Scheduler) PauseSchedule(ctx context.Context, queue QueueName, scheduleID string) (Result, error) {
	if err := checkID(scheduleID); err != nil {
		return Result{}, err
	}

	if c.transport == TransportNATS {
		return c.natsDefine(ctx, queue, contract.Definition{Action: contract.ActionPause, ID: scheduleID}, contract.Event{}, nil)
	}

	return c.result(ctx, request{method: "POST", path: schedulePath(queue, scheduleID, "pause")})
}

// ResumeSchedule continues it from its next occurrence after now.
func (c *Scheduler) ResumeSchedule(ctx context.Context, queue QueueName, scheduleID string) (Result, error) {
	if err := checkID(scheduleID); err != nil {
		return Result{}, err
	}

	if c.transport == TransportNATS {
		return c.natsDefine(ctx, queue, contract.Definition{Action: contract.ActionResume, ID: scheduleID}, contract.Event{}, nil)
	}

	return c.result(ctx, request{method: "POST", path: schedulePath(queue, scheduleID, "resume")})
}

// CancelSchedule stops it for good, kept as history.
func (c *Scheduler) CancelSchedule(ctx context.Context, queue QueueName, scheduleID string) (Result, error) {
	if err := checkID(scheduleID); err != nil {
		return Result{}, err
	}

	if c.transport == TransportNATS {
		return c.natsDefine(ctx, queue, contract.Definition{Action: contract.ActionCancel, ID: scheduleID}, contract.Event{}, nil)
	}

	return c.result(ctx, request{method: "POST", path: schedulePath(queue, scheduleID, "cancel")})
}

// RemoveSchedule deletes it for good, with its revisions.
func (c *Scheduler) RemoveSchedule(ctx context.Context, queue QueueName, scheduleID string) (Result, error) {
	if err := checkID(scheduleID); err != nil {
		return Result{}, err
	}

	if c.transport == TransportNATS {
		return c.natsDefine(ctx, queue, contract.Definition{Action: contract.ActionDelete, ID: scheduleID}, contract.Event{}, nil)
	}

	return c.result(ctx, request{method: "DELETE", path: schedulePath(queue, scheduleID)})
}

// ChangeScheduleData changes the schedule's data, and nothing
// else, in a new revision.
func (c *Scheduler) ChangeScheduleData(ctx context.Context, queue QueueName, scheduleID string, change DataChange) (Result, error) {
	if err := checkID(scheduleID); err != nil {
		return Result{}, err
	}

	if err := checkContentType("content_type", change.ContentType); err != nil {
		return Result{}, err
	}
	if c.transport == TransportNATS {
		return c.natsChangeData(ctx, queue, scheduleID, change)
	}

	req := request{query: url.Values{}}
	if change.ApplyInstant {
		req.query.Set("apply", "instant")
	}

	switch change.Op {
	case DataPut:
		req.method, req.path, req.body, req.contentType = "PUT", schedulePath(queue, scheduleID, "data"), change.Data, change.ContentType
		if req.body == nil {
			req.body = []byte{}
		}
	case DataPatch:
		req.method, req.path, req.body, req.contentType = "PATCH", schedulePath(queue, scheduleID, "data"), change.Data, "application/merge-patch+json"
	case DataRollback:
		req.method, req.path = "POST", schedulePath(queue, scheduleID, "rollback")
		if change.Revision != 0 {
			req.body, req.contentType = []byte(`{"revision":`+strconv.Itoa(change.Revision)+`}`), "application/json"
		}
	default:
		return Result{}, invalidErr("op", fmt.Errorf("data op %d: DataPut, DataPatch or DataRollback", change.Op))
	}
	return c.result(ctx, req)
}

// GetSchedule reads a schedule: ErrNotFound when there is none.
func (c *Scheduler) GetSchedule(ctx context.Context, queue QueueName, scheduleID string) (*Schedule, error) {
	if err := checkID(scheduleID); err != nil {
		return nil, err
	}

	if c.transport == TransportNATS {
		return nil, unsupported("GetSchedule")
	}

	var s Schedule
	if _, err := c.do(ctx, request{method: "GET", path: schedulePath(queue, scheduleID)}, &s); err != nil {
		return nil, err
	}

	return &s, nil
}

func pageQuery(statuses []ScheduleStatus, group, after string, limit int) url.Values {
	v := url.Values{}
	for _, s := range statuses {
		v.Add("status", s)
	}
	if group != "" {
		v.Set("group", group)
	}
	if after != "" {
		v.Set("after", after)
	}
	if limit > 0 {
		v.Set("limit", strconv.Itoa(limit))
	}
	return v
}

// ListSchedules returns a page of the queue's schedules.
// hydra-scheduler lists a group's: set q.Group.
func (c *Scheduler) ListSchedules(ctx context.Context, queue QueueName, q ScheduleQuery) (Page[Schedule], error) {
	if c.transport == TransportNATS {
		return Page[Schedule]{}, unsupported("ListSchedules")
	}

	var p Page[Schedule]
	_, err := c.do(ctx, request{method: "GET", path: schedulePath(queue), query: pageQuery(q.Statuses, q.Group, q.After, q.Limit)}, &p)
	return p, err
}

// AllSchedules iterates over every schedule ListSchedules pages
// through, stopping at the first error.
func (c *Scheduler) AllSchedules(ctx context.Context, queue QueueName, q ScheduleQuery) iter.Seq2[Schedule, error] {
	return pages(func(after string) (Page[Schedule], error) {
		q.After = after
		return c.ListSchedules(ctx, queue, q)
	})
}

// PauseGroup pauses every schedule of the group: of queue in
// hydra-scheduler, or with queue "" of an embedded queue, whose
// groups are global. Result.Changed says how many changed.
func (c *Scheduler) PauseGroup(ctx context.Context, queue QueueName, group string) (Result, error) {
	if c.transport == TransportNATS {
		return c.natsGroup(ctx, queue, group, contract.ActionPause)
	}

	return c.result(ctx, request{method: "POST", path: groupPath(queue, group, "pause")})
}

// ResumeGroup resumes the schedules the group paused, not those
// paused one by one.
func (c *Scheduler) ResumeGroup(ctx context.Context, queue QueueName, group string) (Result, error) {
	if c.transport == TransportNATS {
		return c.natsGroup(ctx, queue, group, contract.ActionResume)
	}

	return c.result(ctx, request{method: "POST", path: groupPath(queue, group, "resume")})
}

// CancelGroup cancels every schedule of the group.
func (c *Scheduler) CancelGroup(ctx context.Context, queue QueueName, group string) (Result, error) {
	if c.transport == TransportNATS {
		return c.natsGroup(ctx, queue, group, contract.ActionCancel)
	}

	return c.result(ctx, request{method: "POST", path: groupPath(queue, group, "cancel")})
}

// RemoveGroup deletes every schedule of the group.
func (c *Scheduler) RemoveGroup(ctx context.Context, queue QueueName, group string) (Result, error) {
	if c.transport == TransportNATS {
		return c.natsGroup(ctx, queue, group, contract.ActionDelete)
	}

	return c.result(ctx, request{method: "DELETE", path: groupPath(queue, group)})
}

// GroupStats counts the group's schedules, and an embedded
// queue's jobs, by status.
func (c *Scheduler) GroupStats(ctx context.Context, queue QueueName, group string) (*GroupStats, error) {
	if c.transport == TransportNATS {
		return nil, unsupported("GroupStats")
	}

	var s GroupStats
	if _, err := c.do(ctx, request{method: "GET", path: groupPath(queue, group)}, &s); err != nil {
		return nil, err
	}

	return &s, nil
}

// GroupMembers returns a page of the ids of the group's
// schedules.
func (c *Scheduler) GroupMembers(ctx context.Context, queue QueueName, group string, q MemberQuery) (Page[string], error) {
	if c.transport == TransportNATS {
		return Page[string]{}, unsupported("GroupMembers")
	}

	var p Page[string]
	_, err := c.do(ctx, request{method: "GET", path: groupPath(queue, group, "members"), query: pageQuery(q.Statuses, "", q.After, q.Limit)}, &p)
	return p, err
}

// AllGroupMembers iterates over every id GroupMembers pages
// through, stopping at the first error.
func (c *Scheduler) AllGroupMembers(ctx context.Context, queue QueueName, group string, q MemberQuery) iter.Seq2[string, error] {
	return pages(func(after string) (Page[string], error) {
		q.After = after
		return c.GroupMembers(ctx, queue, group, q)
	})
}

// pages iterates over the items of every page list returns.
func pages[T any](list func(after string) (Page[T], error)) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		after := ""
		for {
			p, err := list(after)
			if err != nil {
				var zero T
				yield(zero, err)
				return
			}
			for _, it := range p.Items {
				if !yield(it, nil) {
					return
				}
			}
			if p.Next == "" {
				return
			}
			after = p.Next
		}
	}
}
