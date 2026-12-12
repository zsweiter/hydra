// Package contract is the wire contract of hydra-scheduler:
// recurrence definitions and their occurrences as CloudEvents
// 1.0 in binary content mode.
//
// Every attribute travels in a header and the body is the
// event's data, which hydra stores and republishes byte for
// byte without reading it. The recurrence goes in extension
// attributes (recurrence*); occurrences carry hydra* extensions.
//
// Producers build definitions with Definition and Event;
// consumers recognise occurrences with ParseOccurrence. The
// scheduler parses definitions with ParseDefinition. The
// package has no dependencies, so any producer can use it.
//
// See docs/CONTRACT.md for the full contract.
package contract

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// SpecVersion is the CloudEvents version of the contract.
const SpecVersion = "1.0"

// Binding is how a broker carries CloudEvents attributes in
// headers: a prefix per attribute name, except datacontenttype,
// which is the content-type header.
type Binding struct {
	Prefix string
}

// Bindings of the CloudEvents protocol specifications.
var (
	NATS  = Binding{Prefix: "ce-"}
	Kafka = Binding{Prefix: "ce_"}
)

// ContentTypeHeader carries datacontenttype in every binding.
const ContentTypeHeader = "content-type"

// StructuredContentType marks a structured-mode CloudEvent,
// which the contract does not accept.
const StructuredContentType = "application/cloudevents+json"

// Header returns the header name of attribute.
func (b Binding) Header(attribute string) string {
	if attribute == AttrDataContentType {
		return ContentTypeHeader
	}

	return b.Prefix + attribute
}

// Attribute returns the attribute a header carries, if it is a
// CloudEvents header of this binding. Header names are compared
// without case.
func (b Binding) Attribute(header string) (string, bool) {
	h := strings.ToLower(header)
	if h == ContentTypeHeader {
		return AttrDataContentType, true
	}

	if name, ok := strings.CutPrefix(h, b.Prefix); ok && name != "" {
		return name, true
	}

	return "", false
}

// Core CloudEvents attributes.
const (
	AttrSpecVersion     = "specversion"
	AttrID              = "id"
	AttrSource          = "source"
	AttrType            = "type"
	AttrSubject         = "subject"
	AttrTime            = "time"
	AttrDataContentType = "datacontenttype"
	AttrDataSchema      = "dataschema"

	// AttrTraceParent and AttrTraceState are the CloudEvents
	// distributed tracing extension (W3C Trace Context).
	AttrTraceParent = "traceparent"
	AttrTraceState  = "tracestate"
)

// Recurrence extension attributes, set by producers on
// definitions. Names follow the CloudEvents rules: lowercase
// letters and digits, at most 20 characters.
const (
	AttrAction   = "recurrenceaction"   // create (default), replace, pause, resume, cancel, delete, put, patch, rollback
	AttrRecID    = "recurrenceid"       // required: the producer's stable id of the schedule
	AttrRecType  = "recurrencetype"     // cron, rrule, interval, once
	AttrRule     = "recurrencerule"     // expression, ISO 8601 interval, or once: RFC 3339 time or ISO 8601 delay
	AttrOffset   = "recurrenceoffset"   // ISO 8601 duration, may be negative: -PT5M fires five minutes early
	AttrJitter   = "recurrencejitter"   // ISO 8601 duration: spread over [0, jitter), fixed per id
	AttrStart    = "recurrencestart"    // RFC 3339
	AttrEnd      = "recurrenceend"      // RFC 3339
	AttrCount    = "recurrencecount"    // maximum occurrences, 0 = unlimited
	AttrTimezone = "recurrencetimezone" // IANA zone, default UTC
	AttrMisfire  = "recurrencemisfire"  // skip, run_once (default), catch_up
	AttrPriority = "recurrencepriority" // integer, lower first
	AttrTarget   = "recurrencetarget"   // subject or topic of the occurrences, default the definition's
	AttrGroup    = "recurrencegroup"    // group of the schedule; without recurrenceid, the group a state change applies to

	// AttrRevisionTo is the revision whose data a rollback
	// restores; default the one before the current.
	AttrRevisionTo = "recurrencerevision"
)

// RecurrencePrefix starts every recurrence attribute.
const RecurrencePrefix = "recurrence"

// DefinitionPrefix is the default prefix of the subjects (or
// topics) definitions are published on. A definition on
// "schedule.notification.billing" schedules occurrences on
// "notification.billing", so the consumers of that subject only
// ever receive occurrences, and definitions can live in a
// stream of their own.
const DefinitionPrefix = "schedule."

// DefinitionSubject returns the subject to publish the
// definitions of occurrences due on subject, under the default
// prefix.
func DefinitionSubject(subject string) string {
	return DefinitionPrefix + subject
}

var recurrenceAttrs = map[string]bool{
	AttrAction: true, AttrRecID: true, AttrRecType: true, AttrRule: true, AttrOffset: true,
	AttrJitter: true, AttrStart: true, AttrEnd: true, AttrCount: true, AttrTimezone: true,
	AttrMisfire: true, AttrPriority: true, AttrTarget: true, AttrRevisionTo: true, AttrGroup: true,
}

// Hydra extension attributes, set by the scheduler on
// occurrences.
const (
	AttrSchedule   = "hydraschedule"   // recurrenceid of the definition
	AttrOccurrence = "hydraoccurrence" // nominal time, RFC 3339, without offset or jitter
	AttrRevision   = "hydrarevision"   // revision of the definition that produced it
	AttrTrace      = "hydratrace"      // trace id of the change that made that revision
	AttrGroupOf    = "hydragroup"      // recurrencegroup of the definition, when it has one
)

// Actions of AttrAction.
const (
	ActionCreate  = "create"
	ActionReplace = "replace"
	ActionPause   = "pause"
	ActionResume  = "resume"
	ActionCancel  = "cancel"
	ActionDelete  = "delete"

	// Data changes: they change the data of a schedule, the
	// event body its occurrences carry, and nothing else (rule,
	// progress, headers, state).
	ActionPut      = "put"      // the body is the new data
	ActionPatch    = "patch"    // the body is a JSON Merge Patch (RFC 7386) of the data
	ActionRollback = "rollback" // the data of a former revision (AttrRevisionTo)
)

// Recurrence types of AttrRecType.
const (
	TypeCron     = "cron"
	TypeRRule    = "rrule"
	TypeInterval = "interval"
	TypeOnce     = "once"
)

// Misfire policies of AttrMisfire.
const (
	MisfireSkip    = "skip"
	MisfireRunOnce = "run_once"
	MisfireCatchUp = "catch_up"
)

// ErrInvalid reports a definition that breaks the contract.
var ErrInvalid = errors.New("invalid recurrence definition")

// AttrError is an error caused by one attribute of a definition,
// such as ErrInvalid for a rule that does not parse. Attr names
// the attribute; errors.As finds it in a wrapped error.
type AttrError struct {
	Attr string
	Err  error
}

func (e *AttrError) Error() string { return e.Err.Error() }
func (e *AttrError) Unwrap() error { return e.Err }

// NewAttrError returns err as caused by the attribute attr.
func NewAttrError(attr string, err error) error {
	return &AttrError{Attr: attr, Err: err}
}

// Event holds the core attributes of a CloudEvent.
type Event struct {
	ID          string // required, unique per event
	Source      string // required
	Type        string // required
	Subject     string
	Time        time.Time
	ContentType string // the data's media type
	DataSchema  string
	TraceParent string // W3C traceparent, for the trace of the change
	TraceState  string
}

// Attributes returns the event's attributes.
func (e Event) Attributes() map[string]string {
	attrs := map[string]string{
		AttrSpecVersion: SpecVersion,
		AttrID:          e.ID,
		AttrSource:      e.Source,
		AttrType:        e.Type,
	}

	set := func(name, value string) {
		if value != "" {
			attrs[name] = value
		}
	}

	set(AttrSubject, e.Subject)
	set(AttrDataContentType, e.ContentType)
	set(AttrDataSchema, e.DataSchema)
	set(AttrTraceParent, e.TraceParent)
	set(AttrTraceState, e.TraceState)
	if !e.Time.IsZero() {
		attrs[AttrTime] = e.Time.UTC().Format(time.RFC3339Nano)
	}

	return attrs
}

// Definition is a recurrence definition, or a change of its
// state (pause, resume, cancel, delete), carried by an event.
type Definition struct {
	Action string // default ActionCreate
	ID     string // required, but for a change of a whole group

	// Group puts a created or replaced schedule in a group.
	// Without ID, a pause, resume, cancel or delete applies to
	// every schedule of the group (see ChangesGroup).
	Group string

	// For create and replace.
	Type     string
	Rule     string
	Offset   time.Duration
	Jitter   time.Duration
	Start    *time.Time
	End      *time.Time
	Count    int
	Timezone string
	Misfire  string
	Priority int
	Target   string

	// For rollback: the revision whose data is restored, 0 for
	// the one before the current.
	Revision int
}

// ChangesState reports whether the definition only changes the
// state of an existing schedule.
func (d *Definition) ChangesState() bool {
	switch d.Action {
	case ActionPause, ActionResume, ActionCancel, ActionDelete:
		return true
	}

	return false
}

// ChangesGroup reports whether the definition changes the state
// of every schedule of a group: a pause, resume, cancel or
// delete with a group and no id.
func (d *Definition) ChangesGroup() bool {
	return d.ID == "" && d.Group != "" && d.ChangesState()
}

// ChangesData reports whether the definition only changes the
// data of an existing schedule.
func (d *Definition) ChangesData() bool {
	switch d.Action {
	case ActionPut, ActionPatch, ActionRollback:
		return true
	}

	return false
}

// Attributes returns the recurrence attributes of d, after
// checking what can be checked without parsing the rule.
func (d Definition) Attributes() (map[string]string, error) {
	if d.Action == "" {
		d.Action = ActionCreate
	}
	if err := d.validate(); err != nil {
		return nil, err
	}

	attrs := map[string]string{}
	if d.Action != ActionCreate {
		attrs[AttrAction] = d.Action
	}

	if d.ChangesGroup() {
		attrs[AttrGroup] = d.Group
		return attrs, nil
	}

	attrs[AttrRecID] = d.ID
	if d.ChangesState() {
		return attrs, nil
	}
	if d.ChangesData() {
		if d.Revision != 0 {
			attrs[AttrRevisionTo] = strconv.Itoa(d.Revision)
		}
		return attrs, nil
	}

	attrs[AttrRecType] = d.Type
	set := func(name, value string) {
		if value != "" {
			attrs[name] = value
		}
	}
	set(AttrRule, d.Rule)
	set(AttrTimezone, d.Timezone)
	set(AttrMisfire, d.Misfire)
	set(AttrTarget, d.Target)
	set(AttrGroup, d.Group)
	if d.Offset != 0 {
		attrs[AttrOffset] = FormatDuration(d.Offset)
	}
	if d.Jitter != 0 {
		attrs[AttrJitter] = FormatDuration(d.Jitter)
	}
	if d.Start != nil {
		attrs[AttrStart] = d.Start.UTC().Format(time.RFC3339Nano)
	}
	if d.End != nil {
		attrs[AttrEnd] = d.End.UTC().Format(time.RFC3339Nano)
	}
	if d.Count != 0 {
		attrs[AttrCount] = strconv.Itoa(d.Count)
	}
	if d.Priority != 0 {
		attrs[AttrPriority] = strconv.Itoa(d.Priority)
	}

	return attrs, nil
}

func (d *Definition) validate() error {
	switch d.Action {
	case ActionCreate, ActionReplace, ActionPause, ActionResume, ActionCancel, ActionDelete,
		ActionPut, ActionPatch, ActionRollback:
	default:
		return NewAttrError(AttrAction, fmt.Errorf("%w: unknown %s %q", ErrInvalid, AttrAction, d.Action))
	}
	if err := checkGroup(d.Group); err != nil {
		return err
	}
	if d.ChangesGroup() {
		return nil
	}
	if strings.TrimSpace(d.ID) == "" {
		if d.Group != "" {
			return NewAttrError(AttrRecID, fmt.Errorf("%w: %s is required; only %s=%s, %s, %s or %s apply to a whole %s",
				ErrInvalid, AttrRecID, AttrAction, ActionPause, ActionResume, ActionCancel, ActionDelete, AttrGroup))
		}
		return NewAttrError(AttrRecID, fmt.Errorf("%w: %s is required", ErrInvalid, AttrRecID))
	}
	// "#" separates a schedule from its archived revisions.
	if strings.Contains(d.ID, "#") {
		return NewAttrError(AttrRecID, fmt.Errorf("%w: %s must not contain '#'", ErrInvalid, AttrRecID))
	}
	// "|" joins subject and id into the schedule's key
	// (scheduleKey); an id carrying it would collide with
	// another schedule's key and shadow it.
	if strings.Contains(d.ID, "|") {
		return NewAttrError(AttrRecID, fmt.Errorf("%w: %s must not contain '|'", ErrInvalid, AttrRecID))
	}
	if d.Revision != 0 && d.Action != ActionRollback {
		return NewAttrError(AttrRevisionTo, fmt.Errorf("%w: %s is only for %s=%s", ErrInvalid, AttrRevisionTo, AttrAction, ActionRollback))
	}
	if d.Revision < 0 {
		return NewAttrError(AttrRevisionTo, fmt.Errorf("%w: %s must be positive", ErrInvalid, AttrRevisionTo))
	}
	if d.Group != "" && (d.ChangesState() || d.ChangesData()) {
		// Membership changes with the definition (replace); here
		// it would be silently ignored, or read as the whole
		// group when the id is a mistake.
		return NewAttrError(AttrGroup, fmt.Errorf("%w: %s with %s changes one schedule; send %s without %s to change the whole group",
			ErrInvalid, AttrAction+"="+d.Action, AttrRecID, AttrGroup, AttrRecID))
	}
	if d.ChangesData() {
		// Only the data: a rule here would be silently ignored.
		if d.Type != "" || d.Rule != "" || d.Offset != 0 || d.Jitter != 0 || d.Start != nil || d.End != nil ||
			d.Count != 0 || d.Timezone != "" || d.Misfire != "" || d.Priority != 0 || d.Target != "" {
			return NewAttrError(AttrAction, fmt.Errorf("%w: %s=%s changes only the data; send %s to change the rule", ErrInvalid, AttrAction, d.Action, ActionReplace))
		}
		return nil
	}
	if d.ChangesState() {
		return nil
	}

	switch d.Type {
	case TypeCron, TypeRRule, TypeInterval:
		if d.Rule == "" {
			return NewAttrError(AttrRule, fmt.Errorf("%w: %s is required", ErrInvalid, AttrRule))
		}
	case TypeOnce:
	default:
		return NewAttrError(AttrRecType, fmt.Errorf("%w: unknown %s %q", ErrInvalid, AttrRecType, d.Type))
	}
	switch d.Misfire {
	case "", MisfireSkip, MisfireRunOnce, MisfireCatchUp:
	default:
		return NewAttrError(AttrMisfire, fmt.Errorf("%w: unknown %s %q", ErrInvalid, AttrMisfire, d.Misfire))
	}
	if d.Count < 0 {
		return NewAttrError(AttrCount, fmt.Errorf("%w: %s must not be negative", ErrInvalid, AttrCount))
	}
	if d.Jitter < 0 {
		return NewAttrError(AttrJitter, fmt.Errorf("%w: %s must not be negative", ErrInvalid, AttrJitter))
	}
	if d.Start != nil && d.End != nil && d.End.Before(*d.Start) {
		return NewAttrError(AttrEnd, fmt.Errorf("%w: %s is before %s", ErrInvalid, AttrEnd, AttrStart))
	}
	return nil
}

// Headers returns the headers of a definition event in binding:
// the event's attributes and the definition's.
func Headers(b Binding, e Event, d Definition) (map[string]string, error) {
	if e.ID == "" || e.Source == "" || e.Type == "" {
		return nil, fmt.Errorf("%w: id, source and type are required", ErrInvalid)
	}

	rec, err := d.Attributes()
	if err != nil {
		return nil, err
	}

	headers := make(map[string]string, len(rec)+8)
	for name, value := range e.Attributes() {
		headers[b.Header(name)] = value
	}

	for name, value := range rec {
		headers[b.Header(name)] = value
	}

	return headers, nil
}

// ParseDefinition reads the definition carried by attrs, the
// CloudEvents attributes of a message by name (see
// Binding.Attribute). Errors wrap ErrInvalid.
func ParseDefinition(attrs map[string]string) (*Definition, error) {
	if v := attrs[AttrSpecVersion]; v != SpecVersion {
		return nil, NewAttrError(AttrSpecVersion, fmt.Errorf("%w: %s %q, want %s", ErrInvalid, AttrSpecVersion, v, SpecVersion))
	}
	if strings.HasPrefix(strings.ToLower(attrs[AttrDataContentType]), StructuredContentType) {
		return nil, NewAttrError(AttrDataContentType, fmt.Errorf("%w: structured mode is not supported, send a binary-mode CloudEvent", ErrInvalid))
	}
	for _, name := range []string{AttrID, AttrSource, AttrType} {
		if attrs[name] == "" {
			return nil, NewAttrError(name, fmt.Errorf("%w: %s is required", ErrInvalid, name))
		}
	}
	for name := range attrs {
		if strings.HasPrefix(name, RecurrencePrefix) && !recurrenceAttrs[name] {
			return nil, NewAttrError(name, fmt.Errorf("%w: unknown attribute %q", ErrInvalid, name))
		}
	}

	d := &Definition{
		Action:   strings.ToLower(strings.TrimSpace(attrs[AttrAction])),
		ID:       strings.TrimSpace(attrs[AttrRecID]),
		Type:     strings.ToLower(strings.TrimSpace(attrs[AttrRecType])),
		Rule:     strings.TrimSpace(attrs[AttrRule]),
		Timezone: strings.TrimSpace(attrs[AttrTimezone]),
		Misfire:  strings.ToLower(strings.TrimSpace(attrs[AttrMisfire])),
		Target:   strings.TrimSpace(attrs[AttrTarget]),
		Group:    attrs[AttrGroup],
	}
	// The key trims the id, so an id with surrounding
	// whitespace would collide with its trimmed spelling and
	// shadow the schedule another producer created with it.
	if attrs[AttrRecID] != d.ID {
		return nil, NewAttrError(AttrRecID, fmt.Errorf("%w: %s must not have surrounding whitespace", ErrInvalid, AttrRecID))
	}
	if d.Action == "" {
		d.Action = ActionCreate
	}

	var err error
	if d.Offset, err = optDuration(attrs, AttrOffset); err != nil {
		return nil, err
	}
	if d.Jitter, err = optDuration(attrs, AttrJitter); err != nil {
		return nil, err
	}
	if d.Start, err = optTime(attrs, AttrStart); err != nil {
		return nil, err
	}
	if d.End, err = optTime(attrs, AttrEnd); err != nil {
		return nil, err
	}
	if d.Count, err = optInt(attrs, AttrCount); err != nil {
		return nil, err
	}
	if d.Priority, err = optInt(attrs, AttrPriority); err != nil {
		return nil, err
	}
	if d.Revision, err = optInt(attrs, AttrRevisionTo); err != nil {
		return nil, err
	}
	if err := d.validate(); err != nil {
		return nil, err
	}
	return d, nil
}

func optDuration(attrs map[string]string, name string) (time.Duration, error) {
	v := strings.TrimSpace(attrs[name])
	if v == "" {
		return 0, nil
	}
	d, err := ParseDuration(v)
	if err != nil {
		return 0, NewAttrError(name, fmt.Errorf("%w: %s: %v", ErrInvalid, name, err))
	}
	return d, nil
}

func optTime(attrs map[string]string, name string) (*time.Time, error) {
	v := strings.TrimSpace(attrs[name])
	if v == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return nil, NewAttrError(name, fmt.Errorf("%w: %s must be RFC 3339: %v", ErrInvalid, name, err))
	}
	return &t, nil
}

func optInt(attrs map[string]string, name string) (int, error) {
	v := strings.TrimSpace(attrs[name])
	if v == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, NewAttrError(name, fmt.Errorf("%w: %s must be an integer", ErrInvalid, name))
	}
	return n, nil
}

// Occurrence is what an occurrence's hydra attributes say.
type Occurrence struct {
	Schedule string    // recurrenceid of the definition
	At       time.Time // nominal time, without offset or jitter
	Revision int
	Trace    string
	Group    string // recurrencegroup of the definition, if any
}

// ParseOccurrence reads the hydra attributes of an occurrence.
// ok is false when attrs are not one: any other event on the
// subject.
func ParseOccurrence(attrs map[string]string) (o Occurrence, ok bool, err error) {
	if _, isOccurrence := attrs[AttrSchedule]; !isOccurrence {
		return o, false, nil
	}
	o.Schedule = attrs[AttrSchedule]
	o.Trace = attrs[AttrTrace]
	o.Group = attrs[AttrGroupOf]
	if o.At, err = time.Parse(time.RFC3339Nano, attrs[AttrOccurrence]); err != nil {
		return o, true, fmt.Errorf("%s: %w", AttrOccurrence, err)
	}

	if v := attrs[AttrRevision]; v != "" {
		if o.Revision, err = strconv.Atoi(v); err != nil {
			return o, true, fmt.Errorf("%s: %w", AttrRevision, err)
		}
	}

	return o, true, nil
}

// MaxGroupLen is the longest recurrencegroup, in bytes.
const MaxGroupLen = 255

// checkGroup checks a recurrencegroup: at most MaxGroupLen bytes
// of UTF-8, without whitespace, control characters or '|',
// which joins subject and group into the group's key, as it
// does for ids.
func checkGroup(group string) error {
	if group == "" {
		return nil
	}

	bad := func(why string) error {
		return NewAttrError(AttrGroup, fmt.Errorf("%w: %s %s", ErrInvalid, AttrGroup, why))
	}

	if len(group) > MaxGroupLen {
		return bad(fmt.Sprintf("is longer than %d bytes", MaxGroupLen))
	}
	if !utf8.ValidString(group) {
		return bad("is not valid UTF-8")
	}

	for _, r := range group {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return bad("must not have whitespace or control characters")
		}
		if r == '|' {
			return bad("must not contain '|'")
		}
	}

	return nil
}
