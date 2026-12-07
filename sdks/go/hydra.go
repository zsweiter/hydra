// Package hydra is the producer SDK of hydra-scheduler: the
// embedded API of the hydra library, based on it, for the
// scheduler-only deployment. Copy this file into your project
// and rename the package freely; its only dependency is the
// broker client you already have (nats.go).
//
// With hydra embedded, your process runs the scheduler, the
// workers and the producer against its own storage. With
// hydra-scheduler deployed on its own, your process only
// produces: this client speaks the same language as the
// embedded one — QueueName, JobSchedule, ScheduleRule,
// DataChange, DataOp — and carries every call to the scheduler
// over the broker as a definition event. The wire contract
// (docs/CONTRACT.md) never shows through: no headers, no
// subjects with prefixes, no CloudEvents.
//
// Three calls, the embedded library's own:
//
//	// Create a client once, at startup.
//	c, err := hydra.Connect(hydra.Config{URL: "nats://127.0.0.1:4222"})
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer c.Close()
//
//	// A subscription charges on its renewal day, in 30 days.
//	// Upsert is idempotent by id: sending it again changes
//	// nothing, changing it replaces the schedule.
//	err = c.UpsertSchedule(ctx, "payments.charges", hydra.JobSchedule{
//		ID:   "renewal-sub-9",
//		Rule: hydra.OnceRule(nextRenewal),
//		Data: sub,
//	})
//
//	// Only the price changes: only the data changes.
//	err = c.ChangeScheduleData(ctx, "payments.charges", "renewal-sub-9", hydra.DataChange{
//		Op:   hydra.DataPut,
//		Data: upgraded,
//	})
//
//	// A card flagged for review: nothing fires until it resumes.
//	err = c.UpdateScheduleState(ctx, "payments.charges", "renewal-sub-9", hydra.StatePaused)
//
// The queue is the subject your consumers subscribe to: the
// scheduler publishes an occurrence there every time the rule
// fires, next to your regular events. Consumers stay ordinary
// consumers; read where an occurrence comes from with
// ParseOccurrence, or with any CloudEvents SDK.
//
// This SDK is only about schedules: upserting them, changing
// their data and their state. Publishing a plain event on a
// subject is your broker client's job, as it always was.
//
// The scheduler never reads your data: it stores it and
// republishes it byte for byte, whatever its format (JSON,
// Protobuf, Avro...). The one exception is DataPatch, which
// merges JSON (RFC 7386) and therefore needs JSON on both
// sides.
package hydra

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// QueueName is the subject your consumers subscribe to: the
// occurrences of a schedule land there, next to your regular
// events. In the embedded library this is the job queue; over
// the broker it is the subject.
type QueueName = string

// ScheduleType is how a schedule fires.
type ScheduleType = string

const (
	ScheduleTypeCron     ScheduleType = "cron"     // a cron expression
	ScheduleTypeRRule    ScheduleType = "rrule"    // an RFC 5545 RRULE
	ScheduleTypeInterval ScheduleType = "interval" // a fixed interval
	ScheduleTypeOnce     ScheduleType = "once"     // one single time
)

// MisfirePolicy says what happens to occurrences missed while
// no scheduler ran (e.g. after downtime). MisfireSkip is the
// zero value, as the embedded JobSchedule's.
type MisfirePolicy uint8

const (
	// MisfireSkip ignores all missed occurrences and advances
	// to the next scheduled time.
	MisfireSkip MisfirePolicy = iota
	// MisfireRunOnce fires a single job for the most recent
	// missed occurrence.
	MisfireRunOnce
	// MisfireCatchUp fires a job for every missed occurrence.
	MisfireCatchUp
)

// String returns the policy's name, which is what the wire
// contract spells in recurrencemisfire. Unknown values name
// themselves, so a log shows what was sent.
func (p MisfirePolicy) String() string {
	switch p {
	case MisfireSkip:
		return "skip"
	case MisfireRunOnce:
		return "run_once"
	case MisfireCatchUp:
		return "catch_up"
	default:
		return fmt.Sprintf("MisfirePolicy(%d)", uint8(p))
	}
}

// valid reports whether p is one of the enum's values.
func (p MisfirePolicy) valid() bool {
	return p <= MisfireCatchUp
}

// ScheduleRule says when a schedule fires. Build one with
// CronRule, RRuleRule, OnceRule or IntervalRule, and shape it
// with the With* methods.
type ScheduleRule struct {
	// Type is ScheduleTypeCron, ScheduleTypeRRule,
	// ScheduleTypeInterval or ScheduleTypeOnce.
	Type ScheduleType

	// Expression holds the cron or RRULE expression.
	Expression string

	// Interval is the fixed interval, for ScheduleTypeInterval.
	Interval time.Duration

	// StartAt bounds the first occurrence (and is when a once
	// rule fires); EndAt bounds the last.
	StartAt, EndAt *time.Time

	// Timezone is the IANA zone of the rule ("America/Santiago");
	// UTC by default. Ignored for once rules.
	Timezone string

	// Offset shifts every occurrence; negative fires early.
	Offset time.Duration
}

// CronRule creates a cron-based recurrence rule.
func CronRule(expr string) ScheduleRule {
	return ScheduleRule{Type: ScheduleTypeCron, Expression: expr}
}

// RRuleRule creates an RFC 5545 RRULE recurrence rule.
func RRuleRule(expr string) ScheduleRule {
	return ScheduleRule{Type: ScheduleTypeRRule, Expression: expr}
}

// OnceRule creates a rule that fires a single time at at. A
// zero time fires as soon as the schedule is stored.
func OnceRule(at time.Time) ScheduleRule {
	return ScheduleRule{Type: ScheduleTypeOnce, StartAt: &at}
}

// IntervalRule creates a fixed-interval recurrence rule.
func IntervalRule(d time.Duration) ScheduleRule {
	return ScheduleRule{Type: ScheduleTypeInterval, Interval: d}
}

// WithTimezone sets the IANA zone of the rule.
func (r ScheduleRule) WithTimezone(tz string) ScheduleRule {
	r.Timezone = tz
	return r
}

// WithStartAt bounds the first occurrence.
func (r ScheduleRule) WithStartAt(start time.Time) ScheduleRule {
	r.StartAt = &start
	return r
}

// WithEndAt bounds the last occurrence.
func (r ScheduleRule) WithEndAt(end time.Time) ScheduleRule {
	r.EndAt = &end
	return r
}

// WithOffset shifts every occurrence; negative fires early.
func (r ScheduleRule) WithOffset(d time.Duration) ScheduleRule {
	r.Offset = d
	return r
}

// JobSchedule defines a recurring job template. It never
// executes work itself: the scheduler publishes an occurrence
// on its queue every time the rule fires.
type JobSchedule struct {
	// Your stable id of the schedule: consumers see it as
	// hydraschedule on every occurrence. Required, and it must
	// not contain '#' or '|', or surrounding whitespace.
	ID string

	// Rule says when it fires.
	Rule ScheduleRule

	// Data is the body every occurrence carries: opaque, stored
	// and republished byte for byte.
	Data []byte

	// MisfirePolicy handles occurrences missed while no
	// scheduler ran; MisfireSkip by default, as the embedded
	// JobSchedule's zero value.
	MisfirePolicy MisfirePolicy

	// Priority ranks due schedules: lower fires first (0 by
	// default).
	Priority int

	// MaxJobs limits the occurrences; 0 is unlimited.
	MaxJobs int
}

// DataOp is how a data change computes the new data of a
// schedule. The embedded library's own enum.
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

// String returns the op's name, which is what the wire contract
// spells in recurrenceaction. Unknown values name themselves,
// so a log shows what was sent.
func (op DataOp) String() string {
	switch op {
	case DataPut:
		return "put"
	case DataPatch:
		return "patch"
	case DataRollback:
		return "rollback"
	default:
		return fmt.Sprintf("DataOp(%d)", uint8(op))
	}
}

// valid reports whether op is one of the enum's values.
func (op DataOp) valid() bool {
	return op <= DataRollback
}

// DataChange changes the data of a schedule, and nothing else:
// its rule, progress and state stay as they are. Each change
// makes a new revision and archives the current one, so it can
// be rolled back.
type DataChange struct {
	// Op is how the new data is computed.
	Op DataOp

	// Data is the new data (DataPut) or the merge patch
	// (DataPatch).
	Data []byte

	// Revision is the revision whose data DataRollback restores;
	// 0 restores the one before the current.
	Revision int
}

// State is where a schedule is. The zero value is not a state:
// UpdateScheduleState requires one.
type State uint8

const (
	// StateActive: it fires. What a paused schedule resumes to.
	StateActive State = iota
	// StatePaused: it stops firing. Occurrences due while
	// paused are skipped, whatever the misfire policy.
	StatePaused
	// StateCancelled: it stops for good; the record is kept as
	// history, and jobs already delivered are unaffected.
	StateCancelled
	// StateDeleted: the schedule record is removed for good,
	// its body and its archived revisions with it.
	StateDeleted
)

// String returns the state's name. Unknown values name
// themselves, so a log shows what was sent.
func (s State) String() string {
	switch s {
	case StateActive:
		return "active"
	case StatePaused:
		return "paused"
	case StateCancelled:
		return "cancelled"
	case StateDeleted:
		return "deleted"
	default:
		return fmt.Sprintf("State(%d)", uint8(s))
	}
}

// action is the state change the scheduler applies for s: the
// wire spells this state as its action (an active schedule is
// the one a paused one resumes to). Unknown values have none.
func (s State) action() string {
	switch s {
	case StateActive:
		return "resume"
	case StatePaused:
		return "pause"
	case StateCancelled:
		return "cancel"
	case StateDeleted:
		return "delete"
	default:
		return ""
	}
}

// valid reports whether s is one of the enum's values.
func (s State) valid() bool {
	return s <= StateDeleted
}

// Config configures a client. Zero values take the defaults
// documented on each field.
type Config struct {
	// URL of the broker; default nats.DefaultURL.
	URL string

	// Source of the definition events, for tracing ("who made
	// this change"); default "hydra.producer".
	Source string

	// Prefix of the subjects definitions are published on; it
	// must match the scheduler's SCHEDULE_PREFIX. Default
	// "schedule.".
	Prefix string

	// ContentType of the bodies you publish; default
	// "application/octet-stream". It travels with the data, so
	// consumers know its media type.
	ContentType string
}

// Client is the producer API: the embedded library's Producer
// calls that matter to schedules, carried over the broker.
// Create it with Connect.
type Client struct {
	cfg     Config
	nc      *nats.Conn
	publish func(ctx context.Context, subject, id, contentType string, headers map[string]string, data []byte) error
}

// Connect connects to the broker and returns a producer whose
// API is the embedded library's.
func Connect(cfg Config) (*Client, error) {
	if cfg.URL == "" {
		cfg.URL = nats.DefaultURL
	}

	nc, err := nats.Connect(cfg.URL, nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))
	if err != nil {
		return nil, fmt.Errorf("hydra: connect: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("hydra: jetstream: %w", err)
	}

	c := newClient(cfg)
	c.nc = nc
	c.publish = func(ctx context.Context, subject, id, contentType string, headers map[string]string, data []byte) error {
		m := nats.NewMsg(subject)
		m.Data = data
		m.Header = nats.Header{}
		for k, v := range headers {
			m.Header.Set(k, v)
		}
		if contentType != "" {
			m.Header.Set("content-type", contentType)
		}
		// The event id as Nats-Msg-Id: a retried publish of the
		// same event is dropped by the stream.
		_, err := js.PublishMsg(ctx, m, jetstream.WithMsgID(id))
		return err
	}

	return c, nil
}

// newClient builds a client around a publish function: the
// broker wiring for tests.
func newClient(cfg Config) *Client {
	if cfg.Prefix == "" {
		cfg.Prefix = "schedule."
	}
	if cfg.Source == "" {
		cfg.Source = "hydra.producer"
	}
	if cfg.ContentType == "" {
		cfg.ContentType = "application/octet-stream"
	}

	return &Client{cfg: cfg}
}

// Close drains the connection: acknowledgements still buffered
// reach the broker.
func (c *Client) Close() error {
	if c.nc == nil {
		return nil
	}
	return c.nc.Drain()
}

// UpsertSchedule stores the schedule, or replaces the one the
// id holds (the current revision is archived and a new one
// starts, with this rule and data). It is idempotent by id:
// sending the same schedule again changes nothing — the
// scheduler recognises it — and sending a changed one replaces
// it. Occurrences are published on queue.
func (c *Client) UpsertSchedule(ctx context.Context, queue QueueName, schedule JobSchedule) error {
	if err := validQueue(c.cfg.Prefix, queue); err != nil {
		return err
	}
	if err := validID(schedule.ID); err != nil {
		return err
	}
	if err := validRule(schedule.Rule); err != nil {
		return err
	}
	if !schedule.MisfirePolicy.valid() {
		return fmt.Errorf("hydra: unknown misfire policy %s", schedule.MisfirePolicy)
	}

	id := newEventID()
	headers := map[string]string{
		"ce-specversion":      "1.0",
		"ce-id":               id,
		"ce-source":           c.cfg.Source,
		"ce-type":             queue,
		"ce-recurrenceid":     schedule.ID,
		"ce-recurrenceaction": "replace",
		"ce-recurrencetype":   schedule.Rule.Type,
	}
	switch schedule.Rule.Type {
	case ScheduleTypeCron, ScheduleTypeRRule:
		headers["ce-recurrencerule"] = schedule.Rule.Expression
	case ScheduleTypeInterval:
		headers["ce-recurrencerule"] = formatDuration(schedule.Rule.Interval)
	case ScheduleTypeOnce:
		if schedule.Rule.StartAt != nil && !schedule.Rule.StartAt.IsZero() {
			headers["ce-recurrencerule"] = schedule.Rule.StartAt.UTC().Format(time.RFC3339Nano)
		}
	}
	if schedule.Rule.Timezone != "" {
		headers["ce-recurrencetimezone"] = schedule.Rule.Timezone
	}
	if schedule.Rule.Offset != 0 {
		headers["ce-recurrenceoffset"] = formatDuration(schedule.Rule.Offset)
	}
	if schedule.Rule.StartAt != nil && schedule.Rule.Type != ScheduleTypeOnce {
		headers["ce-recurrencestart"] = schedule.Rule.StartAt.UTC().Format(time.RFC3339Nano)
	}
	if schedule.Rule.EndAt != nil {
		headers["ce-recurrenceend"] = schedule.Rule.EndAt.UTC().Format(time.RFC3339Nano)
	}
	if schedule.MaxJobs != 0 {
		headers["ce-recurrencecount"] = strconv.Itoa(schedule.MaxJobs)
	}
	if schedule.Priority != 0 {
		headers["ce-recurrencepriority"] = strconv.Itoa(schedule.Priority)
	}
	// The zero policy is MisfireSkip, and the wire's default is
	// run_once: an upsert states the policy, whatever it is.
	headers["ce-recurrencemisfire"] = schedule.MisfirePolicy.String()

	return c.publish(ctx, c.cfg.Prefix+queue, id, c.cfg.ContentType, headers, schedule.Data)
}

// ChangeScheduleData changes the data of a schedule, and
// nothing else: its rule, progress and state stay as they are.
// Each change makes a new revision and archives the current
// one, so it can be rolled back. The change travels on the
// same subject as the schedule's definitions: the scheduler
// groups them by subject and id, so they apply in the order the
// stream stored them.
func (c *Client) ChangeScheduleData(ctx context.Context, queue QueueName, scheduleID string, change DataChange) error {
	if err := validQueue(c.cfg.Prefix, queue); err != nil {
		return err
	}
	if err := validID(scheduleID); err != nil {
		return err
	}
	if change.Revision < 0 {
		return fmt.Errorf("hydra: the rollback revision must be positive")
	}
	if !change.Op.valid() {
		return fmt.Errorf("hydra: unknown data op %s", change.Op)
	}

	id := newEventID()
	headers := map[string]string{
		"ce-specversion":      "1.0",
		"ce-id":               id,
		"ce-source":           c.cfg.Source,
		"ce-type":             queue,
		"ce-recurrenceid":     scheduleID,
		"ce-recurrenceaction": change.Op.String(),
	}
	contentType := ""

	switch change.Op {
	case DataPut:
		// The data is the whole new body, opaque.
		contentType = c.cfg.ContentType

	case DataPatch:
		// The patch is JSON: RFC 7386 needs JSON on both sides.
		if !json.Valid(change.Data) {
			return fmt.Errorf("hydra: the patch must be a JSON Merge Patch (RFC 7386)")
		}
		contentType = "application/json"

	case DataRollback:
		// The body is ignored: the data comes from the revision.
		if change.Revision != 0 {
			headers["ce-recurrencerevision"] = strconv.Itoa(change.Revision)
		}
	}

	return c.publish(ctx, c.cfg.Prefix+queue, id, contentType, headers, change.Data)
}

// UpdateScheduleState sets where a schedule is: StateActive fires
// it again (a paused one resumes from the next occurrence after
// now, and the occurrences due while paused are skipped,
// whatever the misfire policy), StatePaused stops it,
// StateCancelled stops it for good keeping the record as
// history, and StateDeleted removes the record for good. The
// change travels on the same subject as the schedule's
// definitions.
func (c *Client) UpdateScheduleState(ctx context.Context, queue QueueName, scheduleID string, state State) error {
	if err := validQueue(c.cfg.Prefix, queue); err != nil {
		return err
	}
	if err := validID(scheduleID); err != nil {
		return err
	}
	if !state.valid() {
		return fmt.Errorf("hydra: unknown state %s", state)
	}

	id := newEventID()
	// A state change carries nothing but the action and the id;
	// its body is ignored.
	headers := map[string]string{
		"ce-specversion":      "1.0",
		"ce-id":               id,
		"ce-source":           c.cfg.Source,
		"ce-type":             queue,
		"ce-recurrenceid":     scheduleID,
		"ce-recurrenceaction": state.action(),
	}

	return c.publish(ctx, c.cfg.Prefix+queue, id, "", headers, nil)
}

func validRule(rule ScheduleRule) error {
	switch rule.Type {
	case ScheduleTypeCron, ScheduleTypeRRule:
		if strings.TrimSpace(rule.Expression) == "" {
			return fmt.Errorf("hydra: %s rule is required", rule.Type)
		}
	case ScheduleTypeInterval:
		if rule.Interval <= 0 {
			return fmt.Errorf("hydra: the interval must be positive")
		}
	case ScheduleTypeOnce:
	default:
		return fmt.Errorf("hydra: unknown schedule type %q", rule.Type)
	}

	if rule.StartAt != nil && rule.EndAt != nil && rule.EndAt.Before(*rule.StartAt) {
		return fmt.Errorf("hydra: the end is before the start")
	}
	return nil
}

func validQueue(prefix, queue QueueName) error {
	if queue == "" {
		return fmt.Errorf("hydra: the queue is required")
	}
	if strings.HasPrefix(queue, prefix) {
		return fmt.Errorf("hydra: the queue %q must not start with the definitions prefix %q", queue, prefix)
	}
	if strings.ContainsAny(queue, "*>") {
		return fmt.Errorf("hydra: the queue %q must not contain wildcards", queue)
	}
	for _, r := range queue {
		if r <= ' ' || r == 0x7f {
			return fmt.Errorf("hydra: the queue %q must not contain whitespace or control characters", queue)
		}
	}
	for _, token := range strings.Split(queue, ".") {
		if token == "" {
			return fmt.Errorf("hydra: the queue %q must not contain empty tokens", queue)
		}
	}
	return nil
}

func validID(id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("hydra: the schedule id is required")
	}

	if strings.TrimSpace(id) != id {
		return fmt.Errorf("hydra: the schedule id must not have surrounding whitespace")
	}

	if strings.ContainsAny(id, "#|") {
		return fmt.Errorf("hydra: the schedule id must not contain '#' or '|'")
	}

	return nil
}

var eventSequence atomic.Int64

// newEventID makes the event id: a UUID v4, the shape
// CloudEvents recommends — unique without a counter, and
// unguessable, so it cannot be enumerated by an outsider. The
// scheduler also uses it as the trace of the change when the
// event carries no traceparent.
func newEventID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand does not fail on a working system; a
		// broken one still gets a unique id, from the clock.
		return "evt-" + strconv.FormatInt(time.Now().UnixNano(), 10) + "-" + strconv.FormatInt(eventSequence.Add(1), 10)
	}

	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// formatDuration formats a duration as an ISO 8601 duration:
// PT30S, PT1H30M, P30D, -PT5M.
func formatDuration(d time.Duration) string {
	if d == 0 {
		return "PT0S"
	}

	out, rest := "", d
	if rest < 0 {
		out, rest = "-", -rest
	}

	out += "P"
	if days := rest / (24 * time.Hour); days > 0 {
		out += strconv.FormatInt(int64(days), 10) + "D"
		rest %= 24 * time.Hour
	}

	if rest == 0 {
		return out
	}

	out += "T"
	if hours := rest / time.Hour; hours > 0 {
		out += strconv.FormatInt(int64(hours), 10) + "H"
		rest %= time.Hour
	}

	if minutes := rest / time.Minute; minutes > 0 {
		out += strconv.FormatInt(int64(minutes), 10) + "M"
		rest %= time.Minute
	}

	if rest > 0 {
		out += strconv.FormatFloat(rest.Seconds(), 'f', -1, 64) + "S"
	}

	if strings.HasSuffix(out, "T") {
		out += "0S"
	}

	return out
}

// --- Reading occurrences, on the consumer side. ---

// Occurrence is where a received event comes from: the schedule
// that fired it, the nominal time it was due (without offset),
// the revision of the definition that produced it and the trace
// of the change that made that revision.
type Occurrence struct {
	Schedule string
	At       time.Time
	Revision int
	Trace    string
}

// ParseOccurrence reads the hydra headers of a received
// message, by attribute name, whatever their case on the wire.
// ok is false for any event that is not an occurrence (a plain
// event on the subject).
func ParseOccurrence(headers map[string]string) (Occurrence, bool, error) {
	var occ Occurrence
	schedule, ok := lookup(headers, "hydraschedule")
	if !ok {
		return occ, false, nil
	}

	occ.Schedule = schedule
	occ.Trace = lookupOr(headers, "hydratrace", "")
	at, err := time.Parse(time.RFC3339Nano, lookupOr(headers, "hydraoccurrence", ""))
	if err != nil {
		return occ, true, fmt.Errorf("hydra: bad hydraoccurrence: %w", err)
	}

	occ.At = at
	rev := lookupOr(headers, "hydrarevision", "1")
	if occ.Revision, err = strconv.Atoi(rev); err != nil || occ.Revision < 1 {
		return occ, true, fmt.Errorf("hydra: hydrarevision must be a positive integer, got %q", rev)
	}
	return occ, true, nil
}

func lookup(headers map[string]string, name string) (string, bool) {
	for k, v := range headers {
		if strings.EqualFold(k, name) || strings.EqualFold(strings.TrimPrefix(strings.ToLower(k), "ce-"), name) {
			return v, true
		}
	}
	return "", false
}

func lookupOr(headers map[string]string, name, fallback string) string {
	if v, ok := lookup(headers, name); ok {
		return v
	}
	return fallback
}
