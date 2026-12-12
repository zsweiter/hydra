package httpgateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

// BridgeConfig configures the backend of hydra-scheduler.
type BridgeConfig struct {
	// Source is the CloudEvents source of the definitions the
	// gateway builds from REST requests, when the request names
	// none (default "/hydra/gateway").
	Source string

	// Subjects are the definition subjects requests may write
	// to, as NATS patterns (e.g. "schedule.>", the default: any
	// under the bridge's prefix). Keep them to the subjects the
	// broker's streams capture: occurrences of a queue outside
	// them would have nowhere to go.
	Subjects []string

	// Ingest sizes the batching of writes (see bridge.Ingest).
	Ingest bridge.IngestConfig
}

// BridgeBackend serves the definitions of hydra-scheduler: every
// write becomes the definition a producer would publish on the
// broker, and goes through the bridge as that message would, so
// it is validated, ordered and stored the same way. Reads come
// from the store. It has no jobs: occurrences go to the broker.
type BridgeBackend struct {
	b        *bridge.Bridge
	in       *bridge.Ingest
	store    storage.ScheduleStore
	source   string
	subjects []string
}

// FromBridge returns the backend of a bridge registered with a
// scheduling service on store, for New. Close stops it.
func FromBridge(b *bridge.Bridge, store storage.ScheduleStore, cfg BridgeConfig) *BridgeBackend {
	if cfg.Source == "" {
		cfg.Source = "/hydra/gateway"
	}
	if len(cfg.Subjects) == 0 {
		cfg.Subjects = []string{b.Prefix() + ">"}
	}
	return &BridgeBackend{b: b, in: bridge.NewIngest(b, cfg.Ingest), store: store, source: cfg.Source, subjects: cfg.Subjects}
}

// Close waits for the writes under way.
func (bb *BridgeBackend) Close() {
	bb.in.Close()
}

var (
	_ Schedules    = (*BridgeBackend)(nil)
	_ ScheduleData = (*BridgeBackend)(nil)
	_ Groups       = (*BridgeBackend)(nil)
	_ Events       = (*BridgeBackend)(nil)
)

// DefinitionSubject is where a producer publishes queue's
// definitions.
func (bb *BridgeBackend) DefinitionSubject(queue string) string {
	return bb.b.Prefix() + queue
}

// writable fails unless definitions for queue may be written.
func (bb *BridgeBackend) writable(queue string) error {
	subject := bb.DefinitionSubject(queue)
	for _, p := range bb.subjects {
		if authSubjectMatches(p, subject) {
			return nil
		}
	}
	return invalid("queue", fmt.Errorf("%s is not among the subjects this gateway writes to", subject))
}

// define submits one definition built from a REST request.
func (bb *BridgeBackend) define(ctx context.Context, queue string, d contract.Definition, ev contract.Event, data []byte, req Request) (Outcome, error) {
	if err := bb.writable(queue); err != nil {
		return Outcome{}, err
	}

	id, err := domain.New()
	if err != nil {
		return Outcome{}, err
	}

	ev.ID = id.String()
	if ev.Source == "" {
		ev.Source = bb.source
	}
	if ev.Type == "" {
		ev.Type = queue
	}

	ev.TraceParent, ev.TraceState = req.TraceParent, req.TraceState
	headers, err := contract.Headers(bb.b.Binding(), ev, d)
	if err != nil {
		return Outcome{}, contractError(err)
	}
	h := make(bridge.Header, len(headers))
	for k, v := range headers {
		h[k] = []string{v}
	}

	results, err := bb.in.Submit(ctx, []bridge.Message{{Subject: bb.DefinitionSubject(queue), Header: h, Data: data, ID: ev.ID}})
	if err != nil {
		return Outcome{}, ingestError(err)
	}
	return resultOf(results[0])
}

func ingestError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrUnavailable, err)
}

// contractError names the attribute a contract error is about.
func contractError(err error) error {
	if ae, ok := errors.AsType[*contract.AttrError](err); ok {
		return invalid(ae.Attr, ae.Err)
	}
	return fmt.Errorf("%w: %w", ErrInvalid, err)
}

// resultOf converts the result of a definition.
func resultOf(r bridge.Result) (Outcome, error) {
	switch r.Outcome {
	case bridge.Ack:
		switch r.Effect {
		case bridge.EffectStale:
			return Outcome{}, fmt.Errorf("%w: a newer change of the schedule was saved first", ErrStale)
		case bridge.EffectIgnored:
			return Outcome{}, invalid("recurrence", errors.New("not a definition: no recurrence attributes"))
		case bridge.EffectGroupChanged:
			n := r.Changed
			return Outcome{Effect: EffectGroupChanged, Changed: &n}, nil
		}
		return Outcome{Effect: string(r.Effect), Revision: r.Revision}, nil

	case bridge.Retry:
		if errors.Is(r.Err, bridge.ErrUnknownSchedule) {
			return Outcome{}, fmt.Errorf("%w: %w", ErrNotFound, r.Err)
		}
		return Outcome{}, fmt.Errorf("%w: %w", ErrUnavailable, r.Err)
	}

	err := r.Err
	switch {
	case errors.Is(err, bridge.ErrUnknownSchedule), errors.Is(err, bridge.ErrRevisionNotFound):
		return Outcome{}, fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, bridge.ErrConflict), errors.Is(err, bridge.ErrScheduleEnded):
		return Outcome{}, fmt.Errorf("%w: %w", ErrConflict, err)
	case errors.Is(err, contract.ErrInvalid):
		return Outcome{}, contractError(err)
	case err == nil:
		err = errors.New("discarded")
	}
	return Outcome{}, fmt.Errorf("%w: %w", ErrConflict, err)
}

func (bb *BridgeBackend) UpsertSchedule(ctx context.Context, queue, id string, spec ScheduleSpec, req Request) (Outcome, error) {
	if spec.Name != "" {
		return Outcome{}, invalid("name", errors.New("hydra-scheduler names a schedule by its id; the occurrences' subject is target"))
	}
	if len(spec.Metadata) > 0 {
		return Outcome{}, invalid("metadata", errors.New("only an embedded queue takes it; CloudEvents extensions go in events"))
	}
	data, contentType, err := spec.body()
	if err != nil {
		return Outcome{}, err
	}

	d := contract.Definition{
		Action: contract.ActionReplace, ID: id, Group: spec.Group,
		Type: spec.Rule.Type, Rule: spec.Rule.Expression, Timezone: spec.Rule.Timezone,
		Start: spec.Rule.Start, End: spec.Rule.End,
		Count: spec.MaxJobs, Misfire: spec.Misfire, Priority: spec.Priority, Target: spec.Target,
	}
	if d.Offset, err = durationOf("offset", spec.Offset); err != nil {
		return Outcome{}, err
	}
	if d.Jitter, err = durationOf("jitter", spec.Jitter); err != nil {
		return Outcome{}, err
	}
	ev := contract.Event{Source: spec.Source, Type: spec.Type, ContentType: contentType}
	return bb.define(ctx, queue, d, ev, data, req)
}

func durationOf(field, s string) (time.Duration, error) {
	if s == "" {
		return 0, nil
	}
	d, err := contract.ParseDuration(s)
	if err != nil {
		return 0, invalid(field, fmt.Errorf("an ISO 8601 duration, like PT10M: %w", err))
	}
	return d, nil
}

func (bb *BridgeBackend) ChangeSchedule(ctx context.Context, queue, id, action string, req Request) (Outcome, error) {
	return bb.define(ctx, queue, contract.Definition{Action: action, ID: id}, contract.Event{}, nil, req)
}

func (bb *BridgeBackend) ChangeData(ctx context.Context, queue, id string, spec DataSpec, req Request) (Outcome, error) {
	if spec.Instant {
		return Outcome{}, invalid("apply", errors.New("hydra-scheduler applies data to the occurrences not yet published"))
	}

	ev := contract.Event{ContentType: spec.ContentType}
	if spec.Op == DataPatch {
		ev.ContentType = "application/merge-patch+json"
	}
	return bb.define(ctx, queue, contract.Definition{Action: spec.Op, ID: id, Revision: spec.Revision}, ev, spec.Data, req)
}

func (bb *BridgeBackend) GetSchedule(ctx context.Context, queue, id string) (*Schedule, error) {
	sch, err := bb.store.LoadSchedule(ctx, bridge.ScheduleKey(queue, id))
	if errors.Is(err, storage.ErrScheduleNotFound) {
		return nil, fmt.Errorf("%w: schedule %s", ErrNotFound, id)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	v := bridgeSchedule(sch, queue)
	return &v, nil
}

// ListSchedules lists a group's schedules: the store indexes
// schedules by group, not by subject.
func (bb *BridgeBackend) ListSchedules(ctx context.Context, queue string, q ListQuery) (Page[Schedule], error) {
	if q.Group == "" {
		return Page[Schedule]{}, invalid("group", errors.New("hydra-scheduler lists the schedules of a group"))
	}

	ids, err := bb.GroupMembers(ctx, queue, q.Group, q)
	if err != nil {
		return Page[Schedule]{}, err
	}

	keys := make([]string, len(ids.Items))
	for i, id := range ids.Items {
		keys[i] = bridge.ScheduleKey(queue, id)
	}

	loaded, err := bb.store.LoadSchedules(ctx, keys)
	if err != nil {
		return Page[Schedule]{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}

	byKey := make(map[string]*domain.JobSchedule, len(loaded))
	for _, sch := range loaded {
		byKey[sch.ID] = sch
	}

	page := Page[Schedule]{Next: ids.Next}
	for _, k := range keys {
		if sch := byKey[k]; sch != nil {
			page.Items = append(page.Items, bridgeSchedule(sch, queue))
		}
	}
	return page, nil
}

// GroupsPerQueue is true: hydra-scheduler's groups are per subject.
func (bb *BridgeBackend) GroupsPerQueue() bool { return true }

func (bb *BridgeBackend) ChangeGroup(ctx context.Context, queue, group, action string, req Request) (Outcome, error) {
	return bb.define(ctx, queue, contract.Definition{Action: action, Group: group}, contract.Event{}, nil, req)
}

func (bb *BridgeBackend) GroupStats(ctx context.Context, queue, group string) (*GroupStats, error) {
	counts, err := bb.store.GroupScheduleCounts(ctx, bridge.GroupKey(queue, group))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}

	out := &GroupStats{Group: group, Queue: queue, Schedules: map[string]int64{}}
	for st, n := range counts {
		out.Schedules[st.String()] = n
	}
	return out, nil
}

func (bb *BridgeBackend) GroupMembers(ctx context.Context, queue, group string, q ListQuery) (Page[string], error) {
	statuses, err := scheduleStatuses(q.Statuses)
	if err != nil {
		return Page[string]{}, err
	}

	after := ""
	if q.After != "" {
		after = bridge.ScheduleKey(queue, q.After)
	}

	keys, err := bb.store.GroupMembers(ctx, storage.MemberQuery{
		Group: bridge.GroupKey(queue, group), Statuses: statuses, After: after, Limit: q.Limit + 1,
	})
	if err != nil {
		return Page[string]{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}

	prefix := queue + "|"
	ids := make([]string, len(keys))
	for i, k := range keys {
		ids[i] = strings.TrimPrefix(k, prefix)
	}
	return pageOf(ids, q.Limit), nil
}

// Ingest submits events as definitions published on queue's
// definition subject.
func (bb *BridgeBackend) Ingest(ctx context.Context, queue string, events []Event) ([]EventResult, error) {
	if err := bb.writable(queue); err != nil {
		return nil, err
	}

	binding := bb.b.Binding()
	msgs := make([]bridge.Message, len(events))
	for i, ev := range events {
		h := make(bridge.Header, len(ev.Attributes))
		for name, v := range ev.Attributes {
			h[binding.Header(name)] = []string{v}
		}
		msgs[i] = bridge.Message{Subject: bb.DefinitionSubject(queue), Header: h, Data: ev.Data, ID: ev.Attributes[contract.AttrID]}
	}

	results, err := bb.in.Submit(ctx, msgs)
	if err != nil {
		return nil, ingestError(err)
	}
	out := make([]EventResult, len(results))
	for i, r := range results {
		out[i].Outcome, out[i].Err = resultOf(r)
	}
	return out, nil
}

// bridgeSchedule shows a schedule of hydra-scheduler, by its
// recurrenceid.
func bridgeSchedule(s *domain.JobSchedule, queue string) Schedule {
	rule := ruleSpec(s.Rule)
	v := Schedule{
		ID: strings.TrimPrefix(s.ID, queue+"|"), Queue: queue, Group: bridge.GroupName(s), Status: s.Status.String(),
		Rule: rule, Misfire: misfireName(s.MisfirePolicy), Priority: s.Priority, MaxJobs: s.MaxJobs,
		Occurrences: s.GeneratedJobs, NextRunAt: s.NextRunAt, LastRunAt: s.LastRunAt,
		Revision: bridge.Revision(s), TraceID: bridge.TraceID(s), Target: s.Name,
		Lifecycle: bridge.Lifecycle(s), Version: s.Version, CreatedAt: s.CreatedAt, UpdatedAt: s.UpdatedAt,
	}
	if s.Rule.Offset != 0 {
		v.Offset = contract.FormatDuration(s.Rule.Offset)
	}
	if prev := bridge.PreviousRevision(s); prev != "" {
		v.Previous = strings.TrimPrefix(prev, queue+"|")
	}
	if action, restored := bridge.DataChange(s); action != "" {
		if v.Lifecycle == nil {
			v.Lifecycle = map[string]string{}
		}
		v.Lifecycle["data_action"] = action
		if restored > 0 {
			v.Lifecycle["restored"] = fmt.Sprint(restored)
		}
	}
	if len(v.Lifecycle) == 0 {
		v.Lifecycle = nil
	}
	return v
}
