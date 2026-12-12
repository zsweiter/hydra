package client

import (
	"encoding/json"
	"fmt"
	"mime"
	"strings"
	"time"
	"unicode/utf8"
)

// QueueName is the queue a schedule belongs to: in
// hydra-scheduler, the subject its occurrences go to.
type QueueName = string

// MisfirePolicy says what happens to occurrences missed while
// no scheduler ran. MisfireSkip is the zero value, as the
// embedded JobSchedule's.
type MisfirePolicy uint8

const (
	// MisfireSkip ignores missed occurrences and advances to the
	// next scheduled time.
	MisfireSkip MisfirePolicy = iota
	// MisfireRunOnce fires once for the most recent missed
	// occurrence.
	MisfireRunOnce
	// MisfireCatchUp fires every missed occurrence.
	MisfireCatchUp
)

// String returns the policy's name, as the gateway spells it.
func (p MisfirePolicy) String() string {
	switch p {
	case MisfireSkip:
		return "skip"
	case MisfireRunOnce:
		return "run_once"
	case MisfireCatchUp:
		return "catch_up"
	}
	return fmt.Sprintf("MisfirePolicy(%d)", uint8(p))
}

// JobSchedule defines a recurring job template: the scheduler
// fires an occurrence on its queue every time the rule fires.
// The embedded library's and the NATS SDK's own.
type JobSchedule struct {
	// Your stable id of the schedule. Required, without '#' or
	// '|'.
	ID string

	// Rule says when it fires.
	Rule ScheduleRule

	// Data is the body every occurrence carries, of
	// ContentType (application/json by default when it is JSON).
	Data        []byte
	ContentType string

	MisfirePolicy MisfirePolicy
	Priority      int // lower fires first
	MaxJobs       int // occurrences at most; 0 is unlimited

	// Group puts the schedule in a group: PauseGroup and the
	// others change the whole group at once.
	Group string

	// An embedded queue only.
	Name     string
	Metadata map[string]string

	// hydra-scheduler only: the occurrences' CloudEvents type
	// (default: the queue) and source, the subject they go to
	// (default: the queue), and a random delay up to Jitter.
	Type   string
	Source string
	Target string
	Jitter time.Duration
}

// wireSchedule is the body of an upsert.
type wireSchedule struct {
	Rule        wireRule          `json:"rule"`
	Data        json.RawMessage   `json:"data,omitempty"`
	DataBase64  []byte            `json:"data_base64,omitempty"`
	ContentType string            `json:"content_type,omitempty"`
	Group       string            `json:"group,omitempty"`
	Misfire     string            `json:"misfire"`
	Priority    int               `json:"priority,omitempty"`
	MaxJobs     int               `json:"max_jobs,omitempty"`
	Name        string            `json:"name,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	Type        string            `json:"type,omitempty"`
	Source      string            `json:"source,omitempty"`
	Target      string            `json:"target,omitempty"`
	Offset      string            `json:"offset,omitempty"`
	Jitter      string            `json:"jitter,omitempty"`
}

func (s JobSchedule) wire() (wireSchedule, error) {
	rule, err := s.Rule.wire()
	if err != nil {
		return wireSchedule{}, err
	}

	w := wireSchedule{
		Rule: rule, ContentType: s.ContentType, Group: s.Group, Misfire: s.MisfirePolicy.String(),
		Priority: s.Priority, MaxJobs: s.MaxJobs, Name: s.Name, Metadata: s.Metadata,
		Type: s.Type, Source: s.Source, Target: s.Target,
	}
	if s.Rule.Offset != 0 {
		w.Offset = isoDuration(s.Rule.Offset)
	}
	if s.Jitter != 0 {
		w.Jitter = isoDuration(s.Jitter)
	}
	if len(s.Data) > 0 {
		if isJSON(s.ContentType) && json.Valid(s.Data) {
			w.Data = s.Data
		} else {
			w.DataBase64 = s.Data
		}
	}

	return w, nil
}

// checkText refuses text that is not UTF-8: JSON would turn it
// into U+FFFD, another value than the one sent, and the contract
// refuses it.
func (s JobSchedule) checkText() error {
	for field, v := range map[string]string{
		"id": s.ID, "rule.expression": s.Rule.Expression, "rule.timezone": s.Rule.Timezone,
		"content_type": s.ContentType, "group": s.Group, "name": s.Name,
		"type": s.Type, "source": s.Source, "target": s.Target,
	} {
		if !utf8.ValidString(v) {
			return invalidErr(field, fmt.Errorf("%q is not valid UTF-8", v))
		}
	}
	for k, v := range s.Metadata {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return invalidErr("metadata", fmt.Errorf("%q: %q is not valid UTF-8", k, v))
		}
	}
	return checkContentType("content_type", s.ContentType)
}

// checkContentType refuses a content type that is not a media
// type: it travels in a header, which could not carry it, and
// consumers read it.
func checkContentType(field, ct string) error {
	if ct == "" {
		return nil
	}
	if _, _, err := mime.ParseMediaType(ct); err != nil {
		return invalidErr(field, fmt.Errorf("%q is not a media type: %w", ct, err))
	}
	return nil
}

// isJSON reports whether a content type is JSON; empty is.
func isJSON(contentType string) bool {
	if contentType == "" {
		return true
	}
	mt, _, err := mime.ParseMediaType(contentType)
	return err == nil && (mt == "application/json" || strings.HasSuffix(mt, "+json"))
}

// Effect is what a change did.
type Effect = string

const (
	EffectRegistered   Effect = "registered"
	EffectUnchanged    Effect = "unchanged"
	EffectPaused       Effect = "paused"
	EffectResumed      Effect = "resumed"
	EffectCancelled    Effect = "cancelled"
	EffectDeleted      Effect = "deleted"
	EffectDataChanged  Effect = "data_changed"
	EffectGroupChanged Effect = "group_changed"

	// EffectAccepted: over NATS, the stream stored the change;
	// the scheduler applies it next, in order. Whether it was
	// valid shows in the scheduler's logs and metrics.
	EffectAccepted Effect = "accepted"
)

// Result is what a change did.
type Result struct {
	Effect   Effect `json:"effect"`
	Revision int    `json:"revision,omitempty"`
	Changed  int    `json:"changed,omitempty"` // schedules a group change changed

	// Warning reports what a change left out, e.g. the members
	// of a group it could not change.
	Warning string `json:"warning,omitempty"`
}

// ScheduleStatus is where a schedule is.
type ScheduleStatus = string

const (
	ScheduleActive    ScheduleStatus = "active"
	SchedulePaused    ScheduleStatus = "paused"
	ScheduleFinished  ScheduleStatus = "finished"
	ScheduleCancelled ScheduleStatus = "cancelled"
	ScheduleArchived  ScheduleStatus = "archived" // a former revision
)

// Schedule is a stored schedule.
type Schedule struct {
	ID          string            `json:"id"`
	Queue       QueueName         `json:"queue"`
	Name        string            `json:"name,omitempty"`
	Group       string            `json:"group,omitempty"`
	Status      ScheduleStatus    `json:"status"`
	Rule        ScheduleRule      `json:"rule"`
	Misfire     string            `json:"misfire"`
	Priority    int               `json:"priority,omitempty"`
	MaxJobs     int               `json:"max_jobs,omitempty"`
	Occurrences int               `json:"occurrences"`
	NextRunAt   *time.Time        `json:"next_run_at,omitempty"`
	LastRunAt   *time.Time        `json:"last_run_at,omitempty"`
	Revision    int               `json:"revision"`
	Previous    string            `json:"previous,omitempty"` // the archived revision this one replaced
	TraceID     string            `json:"trace_id,omitempty"`
	Target      string            `json:"target,omitempty"`
	Lifecycle   map[string]string `json:"lifecycle,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	Version     int64             `json:"version,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// UnmarshalJSON reads a schedule, its offset into its rule.
func (s *Schedule) UnmarshalJSON(b []byte) error {
	type plain Schedule
	var w struct {
		plain
		Offset string `json:"offset"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}

	*s = Schedule(w.plain)
	if w.Offset != "" {
		d, err := parseISODuration(w.Offset)
		if err != nil {
			return err
		}
		s.Rule.Offset = d
	}
	return nil
}

// ScheduleQuery filters and pages ListSchedules.
type ScheduleQuery struct {
	Statuses []ScheduleStatus // only these
	Group    string           // only this group's (required by hydra-scheduler)
	After    string           // the Next of the previous page
	Limit    int              // 1 to 1000; 0: the gateway's default (100)
}

// MemberQuery filters and pages GroupMembers.
type MemberQuery struct {
	Statuses []ScheduleStatus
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
	Queue     QueueName        `json:"queue,omitempty"`
	Schedules map[string]int64 `json:"schedules"`
	Jobs      map[string]int64 `json:"jobs,omitempty"`
}

// DataOp is how a data change computes the new data of a
// schedule.
type DataOp uint8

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

// DataChange changes the data of a schedule, and nothing else:
// its rule, progress and state stay as they are, and the former
// data is kept in a revision, to roll back to.
type DataChange struct {
	Op DataOp

	// Data is the new data (DataPut), of ContentType, or the
	// merge patch (DataPatch).
	Data        []byte
	ContentType string

	// Revision is the revision whose data DataRollback restores;
	// 0 restores the one before the current.
	Revision int

	// ApplyInstant rewrites an embedded queue's pending jobs of
	// the schedule too, not only the next occurrences.
	ApplyInstant bool
}
