package httpgateway

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Capabilities are the interfaces a backend may implement: New
// serves the routes of those it does, and GET /v1/capabilities
// lists them. FromQueue and FromBridge return the backends of
// hydra's two targets.
//
// Every method takes the queue (a subject, in hydra-scheduler)
// the request names; a schedule, job or group of another queue
// is not found.
type (
	// Schedules defines, reads and changes the state of
	// schedules.
	Schedules interface {
		// UpsertSchedule creates the schedule id, or replaces it
		// with spec.
		UpsertSchedule(ctx context.Context, queue, id string, spec ScheduleSpec, req Request) (Outcome, error)

		// ChangeSchedule pauses, resumes, cancels (kept as
		// history) or deletes a schedule: action is one of the
		// Action constants.
		ChangeSchedule(ctx context.Context, queue, id, action string, req Request) (Outcome, error)

		GetSchedule(ctx context.Context, queue, id string) (*Schedule, error)

		// ListSchedules pages through the schedules of queue.
		ListSchedules(ctx context.Context, queue string, q ListQuery) (Page[Schedule], error)
	}

	// ScheduleData changes the data of a schedule, keeping the
	// former as a revision.
	ScheduleData interface {
		ChangeData(ctx context.Context, queue, id string, change DataSpec, req Request) (Outcome, error)
	}

	// Groups changes and reads groups of schedules. Groups are
	// per queue when GroupsPerQueue reports true (hydra-scheduler)
	// and global otherwise (an embedded queue), and the queue
	// passed is then "".
	Groups interface {
		GroupsPerQueue() bool
		ChangeGroup(ctx context.Context, queue, group, action string, req Request) (Outcome, error)
		GroupStats(ctx context.Context, queue, group string) (*GroupStats, error)
		GroupMembers(ctx context.Context, queue, group string, q ListQuery) (Page[string], error)
	}

	// Jobs submits, deletes and lists the jobs of a queue.
	Jobs interface {
		SubmitJob(ctx context.Context, queue string, spec JobSpec) (*Job, error)
		RemoveJob(ctx context.Context, queue, id string) error
		ListJobs(ctx context.Context, queue string, q JobQuery) ([]Job, error)
	}

	// DeadLetters lists and requeues the jobs that exhausted
	// their attempts.
	DeadLetters interface {
		ListDeadLetters(ctx context.Context, queue string) ([]DeadLetter, error)
		RequeueDeadLetter(ctx context.Context, queue, id string) error
	}

	// Events takes CloudEvents as a producer publishes them on
	// the broker, carrying recurrence attributes: the
	// definitions of hydra-scheduler without a broker hop.
	Events interface {
		// DefinitionSubject is the subject a definition for
		// queue is published on, the one its permission names.
		DefinitionSubject(queue string) string
		Ingest(ctx context.Context, queue string, events []Event) ([]EventResult, error)
	}
)

// Actions on a schedule or a group.
const (
	ActionPause  = "pause"
	ActionResume = "resume"
	ActionCancel = "cancel"
	ActionDelete = "delete"
)

// Request is what a write knows of its request: who sent it
// and the trace it belongs to.
type Request struct {
	Identity    *Identity
	TraceParent string // W3C traceparent, when sent
	TraceState  string
}

// ScheduleSpec is the body of PUT .../schedules/{id}.
type ScheduleSpec struct {
	Rule RuleSpec `json:"rule"`

	// Data is the payload of every occurrence: a JSON value, or
	// DataBase64 for any other bytes. At most one of them.
	Data        json.RawMessage `json:"data,omitempty"`
	DataBase64  []byte          `json:"data_base64,omitempty"`
	ContentType string          `json:"content_type,omitempty"`

	Group    string `json:"group,omitempty"`
	Misfire  string `json:"misfire,omitempty"` // skip, run_once, catch_up; empty: the target's default
	Priority int    `json:"priority,omitempty"`
	MaxJobs  int    `json:"max_jobs,omitempty"` // occurrences at most; 0: unlimited

	// An embedded queue only.
	Name     string            `json:"name,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`

	// Offset moves every occurrence (an ISO 8601 duration,
	// negative fires early).
	Offset string `json:"offset,omitempty"`

	// hydra-scheduler only: the occurrences' CloudEvents type
	// (default: the queue) and source, the subject they go to
	// (default: the queue), and a random delay up to Jitter (an
	// ISO 8601 duration).
	Type   string `json:"type,omitempty"`
	Source string `json:"source,omitempty"`
	Target string `json:"target,omitempty"`
	Jitter string `json:"jitter,omitempty"`
}

// RuleSpec is when a schedule fires.
type RuleSpec struct {
	Type string `json:"type"` // cron, rrule, interval, once

	// Expression is a cron expression, an RRULE, an ISO 8601
	// duration (interval), or for once an RFC 3339 time or an
	// ISO 8601 duration from now.
	Expression string `json:"expression"`

	Timezone string     `json:"timezone,omitempty"`
	Start    *time.Time `json:"start,omitempty"`
	End      *time.Time `json:"end,omitempty"`
}

// body returns the data spec carries and its content type.
func (s ScheduleSpec) body() ([]byte, string, error) {
	return dataOf(s.Data, s.DataBase64, s.ContentType)
}

// dataOf picks the data of a JSON body: a JSON value or base64
// bytes, and its content type (JSON by default for the first).
func dataOf(value json.RawMessage, raw []byte, contentType string) ([]byte, string, error) {
	switch {
	case len(value) > 0 && len(raw) > 0:
		return nil, "", invalid("data", errors.New("send data or data_base64, not both"))
	case len(value) > 0:
		if contentType == "" {
			contentType = "application/json"
		}
		return []byte(value), contentType, nil
	case len(raw) > 0:
		return raw, contentType, nil
	}
	return nil, contentType, nil
}

// DataSpec is a change of a schedule's data.
type DataSpec struct {
	Op          string // put, patch, rollback
	Data        []byte // put: the new data; patch: a JSON Merge Patch
	ContentType string
	Revision    int  // rollback: the revision restored; 0: the one before the current
	Instant     bool // an embedded queue: rewrite pending jobs too (ApplyInstant)
}

// Data operations.
const (
	DataPut      = "put"
	DataPatch    = "patch"
	DataRollback = "rollback"
)

// Outcome is what a write did.
type Outcome struct {
	// Effect is registered, unchanged, paused, resumed,
	// cancelled, deleted, data_changed or group_changed.
	Effect   string `json:"effect"`
	Revision int    `json:"revision,omitempty"`
	Changed  *int   `json:"changed,omitempty"` // schedules a group change changed

	// Warning reports what a change left out, e.g. the members
	// of a group it could not change.
	Warning string `json:"warning,omitempty"`
}

// Effects.
const (
	EffectRegistered   = "registered"
	EffectUnchanged    = "unchanged"
	EffectPaused       = "paused"
	EffectResumed      = "resumed"
	EffectCancelled    = "cancelled"
	EffectDeleted      = "deleted"
	EffectDataChanged  = "data_changed"
	EffectGroupChanged = "group_changed"
)

// actionEffects is the effect of each action.
var actionEffects = map[string]string{
	ActionPause:  EffectPaused,
	ActionResume: EffectResumed,
	ActionCancel: EffectCancelled,
	ActionDelete: EffectDeleted,
}

// Schedule is a schedule as the gateway shows it.
type Schedule struct {
	ID          string            `json:"id"`
	Queue       string            `json:"queue"`
	Name        string            `json:"name,omitempty"`
	Group       string            `json:"group,omitempty"`
	Status      string            `json:"status"`
	Rule        RuleSpec          `json:"rule"`
	Offset      string            `json:"offset,omitempty"`
	Misfire     string            `json:"misfire"`
	Priority    int               `json:"priority,omitempty"`
	MaxJobs     int               `json:"max_jobs,omitempty"`
	Occurrences int               `json:"occurrences"`
	NextRunAt   *time.Time        `json:"next_run_at,omitempty"`
	LastRunAt   *time.Time        `json:"last_run_at,omitempty"`
	Revision    int               `json:"revision"`
	Previous    string            `json:"previous,omitempty"`
	TraceID     string            `json:"trace_id,omitempty"`
	Target      string            `json:"target,omitempty"`
	Lifecycle   map[string]string `json:"lifecycle,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	Version     int64             `json:"version,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// ListQuery pages through a list: After is the last ID of the
// previous page.
type ListQuery struct {
	Statuses []string
	Group    string
	After    string
	Limit    int
}

// Page is one page of a list; Next, when set, is the After of
// the next.
type Page[T any] struct {
	Items []T    `json:"items"`
	Next  string `json:"next,omitempty"`
}

// GroupStats counts a group's schedules, and an embedded
// queue's jobs, by status.
type GroupStats struct {
	Group     string           `json:"group"`
	Queue     string           `json:"queue,omitempty"`
	Schedules map[string]int64 `json:"schedules"`
	Jobs      map[string]int64 `json:"jobs,omitempty"`
}

// JobSpec is the body of POST .../jobs.
type JobSpec struct {
	Name           string            `json:"name,omitempty"`
	Data           json.RawMessage   `json:"data,omitempty"`
	DataBase64     []byte            `json:"data_base64,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	RunAt          *time.Time        `json:"run_at,omitempty"`
	Priority       int               `json:"priority,omitempty"`
	MaxAttempts    int               `json:"max_attempts,omitempty"`
	Group          string            `json:"group,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
}

// Job is a job as the gateway shows it.
type Job struct {
	ID          string            `json:"id"`
	Queue       string            `json:"queue"`
	Name        string            `json:"name,omitempty"`
	Group       string            `json:"group,omitempty"`
	ScheduleID  string            `json:"schedule_id,omitempty"`
	Status      string            `json:"status"`
	Attempts    int               `json:"attempts"`
	MaxAttempts int               `json:"max_attempts,omitempty"` // 0 on submit: the queue's default
	Priority    int               `json:"priority,omitempty"`
	RunAt       time.Time         `json:"run_at"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// JobQuery lists the jobs of a schedule or of a group.
type JobQuery struct {
	Schedule string
	Group    string
	Statuses []string
	Before   time.Time
	Limit    int
}

// DeadLetter is a job that exhausted its attempts.
type DeadLetter struct {
	ID       string    `json:"id"`
	Queue    string    `json:"queue"`
	Error    string    `json:"error"`
	Attempts int       `json:"attempts"`
	FailedAt time.Time `json:"failed_at"`
}

// Event is a CloudEvent in binary form: its attributes, its
// extensions included, by name, and its data.
type Event struct {
	Attributes map[string]string
	Data       []byte
}

// EventResult is the result of one event of an ingest: its
// outcome, or the error that rejected it.
type EventResult struct {
	Outcome Outcome
	Err     error
}
