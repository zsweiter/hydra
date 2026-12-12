package httpgateway

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zsweiter/hydra"
	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

// dataChanger is the part of an embedded queue changing data.
type dataChanger interface {
	ChangeScheduleData(ctx context.Context, queue hydra.QueueName, scheduleID string, change hydra.DataChange) (hydra.DataChangeResult, error)
}

// QueueBackend serves an embedded queue: its schedules, their
// data, its groups (global), jobs and dead letters. Writes need
// the queue started; reads do not.
type QueueBackend struct {
	q   hydra.Queue
	now func() time.Time
}

// FromQueue returns the backend of an embedded queue, for New.
func FromQueue(q hydra.Queue) *QueueBackend {
	return &QueueBackend{q: q, now: time.Now}
}

var (
	_ Schedules    = (*QueueBackend)(nil)
	_ ScheduleData = (*QueueBackend)(nil)
	_ Groups       = (*QueueBackend)(nil)
	_ Jobs         = (*QueueBackend)(nil)
	_ DeadLetters  = (*QueueBackend)(nil)
)

// queueError gives an error of the queue its kind.
func queueError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, hydra.ErrScheduleNotFound), errors.Is(err, storage.ErrJobNotFound), errors.Is(err, hydra.ErrRevisionNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, hydra.ErrStaleVersion):
		return fmt.Errorf("%w: %w", ErrStale, err)
	case errors.Is(err, hydra.ErrScheduleEnded), errors.Is(err, hydra.ErrVersionRequired), errors.Is(err, storage.ErrJobNotRemovable):
		return fmt.Errorf("%w: %w", ErrConflict, err)
	case errors.Is(err, hydra.ErrInvalidGroup):
		return invalid("group", err)
	case errors.Is(err, hydra.ErrZoneConflict), errors.Is(err, hydra.ErrStartConflict):
		return invalid("rule", err)
	case strings.Contains(err.Error(), "queue is not running"):
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return err
}

// own returns the schedule id of queue.
func (b *QueueBackend) own(ctx context.Context, queue, id string) (*hydra.JobSchedule, error) {
	sch, err := b.q.GetSchedule(ctx, id)
	if err != nil {
		return nil, queueError(err)
	}

	if sch == nil || string(sch.Queue) != queue || sch.Status == hydra.ScheduleArchived {
		return nil, fmt.Errorf("%w: schedule %s", ErrNotFound, id)
	}

	return sch, nil
}

func (b *QueueBackend) UpsertSchedule(ctx context.Context, queue, id string, spec ScheduleSpec, _ Request) (Outcome, error) {
	for field, v := range map[string]string{"type": spec.Type, "source": spec.Source, "target": spec.Target, "jitter": spec.Jitter} {
		if v != "" {
			return Outcome{}, invalid(field, errors.New("only hydra-scheduler takes it"))
		}
	}

	if strings.Contains(id, "#") {
		return Outcome{}, invalid("id", errors.New("must not contain '#': it names archived revisions"))
	}

	rule, err := ruleOf(spec.Rule, b.now())
	if err != nil {
		return Outcome{}, err
	}

	if spec.Offset != "" {
		offset, err := contract.ParseDuration(spec.Offset)
		if err != nil {
			return Outcome{}, invalid("offset", err)
		}
		rule = rule.WithOffset(offset)
	}

	data, contentType, err := spec.body()
	if err != nil {
		return Outcome{}, err
	}

	misfire, err := misfireOf(spec.Misfire)
	if err != nil {
		return Outcome{}, err
	}

	if spec.MaxJobs < 0 {
		return Outcome{}, invalid("max_jobs", errors.New("must be positive"))
	}

	if err := hydra.ValidateGroup(spec.Group); err != nil {
		return Outcome{}, invalid("group", err)
	}

	cur, err := b.q.GetSchedule(ctx, id)
	switch {
	case errors.Is(err, hydra.ErrScheduleNotFound):
		cur = nil
	case err != nil:
		return Outcome{}, queueError(err)
	case cur != nil && string(cur.Queue) != queue:
		return Outcome{}, fmt.Errorf("%w: schedule %s belongs to another queue", ErrConflict, id)
	}

	sch := hydra.NewJobSchedule(id, spec.Name, data, rule)
	sch.Group = spec.Group
	sch.MisfirePolicy = misfire
	sch.Priority = spec.Priority
	sch.MaxJobs = spec.MaxJobs
	maps.Copy(sch.Metadata, spec.Metadata)
	if contentType != "" {
		sch.Metadata["content-type"] = contentType
	}

	if err := b.q.UpsertSchedule(ctx, hydra.QueueName(queue), sch); err != nil {
		return Outcome{}, queueError(err)
	}

	o := Outcome{Effect: EffectRegistered, Revision: 1}
	if cur != nil {
		o.Revision = hydra.Revision(cur) + 1
		if saved, err := b.q.GetSchedule(ctx, id); err == nil && saved != nil {
			o.Revision = max(hydra.Revision(saved), 2)
		}
	}
	return o, nil
}

func (b *QueueBackend) ChangeSchedule(ctx context.Context, queue, id, action string, _ Request) (Outcome, error) {
	cur, err := b.own(ctx, queue, id)
	if err != nil {
		return Outcome{}, err
	}

	unchanged := action == ActionPause && cur.Status == hydra.SchedulePaused ||
		action == ActionResume && cur.Status == hydra.ScheduleActive ||
		action == ActionCancel && cur.Status == hydra.ScheduleCancelled
	if unchanged {
		return Outcome{Effect: EffectUnchanged}, nil
	}

	qn := hydra.QueueName(queue)
	switch action {
	case ActionPause:
		err = b.q.PauseSchedule(ctx, qn, id)
	case ActionResume:
		err = b.q.ResumeSchedule(ctx, qn, id)
	case ActionCancel:
		err = b.q.CancelSchedule(ctx, qn, id)
	case ActionDelete:
		err = b.q.RemoveSchedule(ctx, qn, id)
	default:
		return Outcome{}, invalid("action", fmt.Errorf("unknown %q", action))
	}

	if err != nil {
		return Outcome{}, queueError(err)
	}

	return Outcome{Effect: actionEffects[action]}, nil
}

func (b *QueueBackend) GetSchedule(ctx context.Context, queue, id string) (*Schedule, error) {
	sch, err := b.own(ctx, queue, id)
	if err != nil {
		return nil, err
	}
	v := queueSchedule(sch)
	return &v, nil
}

func (b *QueueBackend) ListSchedules(ctx context.Context, queue string, q ListQuery) (Page[Schedule], error) {
	statuses, err := scheduleStatuses(q.Statuses)
	if err != nil {
		return Page[Schedule]{}, err
	}

	if len(statuses) == 0 {
		// Schedules, not their archived revisions.
		statuses = []hydra.ScheduleStatus{hydra.ScheduleActive, hydra.SchedulePaused, hydra.ScheduleFinished, hydra.ScheduleCancelled}
	}

	// The cursor is an offset: the queue lists by page.
	offset := 0
	if q.After != "" {
		if offset, err = strconv.Atoi(q.After); err != nil || offset < 0 {
			return Page[Schedule]{}, invalid("after", errors.New("not a cursor this list returned"))
		}
	}

	list, err := b.q.ListSchedules(ctx, hydra.ScheduleQuery{
		Queue: hydra.QueueName(queue), Group: q.Group, Statuses: statuses, Limit: q.Limit + 1, Offset: offset,
	})
	if err != nil {
		return Page[Schedule]{}, queueError(err)
	}

	var page Page[Schedule]
	if len(list) > q.Limit {
		list = list[:q.Limit]
		page.Next = strconv.Itoa(offset + q.Limit)
	}

	for _, sch := range list {
		page.Items = append(page.Items, queueSchedule(sch))
	}

	return page, nil
}

func (b *QueueBackend) ChangeData(ctx context.Context, queue, id string, spec DataSpec, _ Request) (Outcome, error) {
	dc, ok := b.q.(dataChanger)
	if !ok {
		return Outcome{}, fmt.Errorf("%w: this queue does not change data", ErrUnsupported)
	}
	if _, err := b.own(ctx, queue, id); err != nil {
		return Outcome{}, err
	}

	change := hydra.DataChange{Data: spec.Data, Revision: spec.Revision}
	switch spec.Op {
	case DataPut:
		change.Op = hydra.DataPut
	case DataPatch:
		change.Op = hydra.DataPatch
	case DataRollback:
		change.Op = hydra.DataRollback
	default:
		return Outcome{}, invalid("op", fmt.Errorf("unknown %q", spec.Op))
	}
	if spec.Instant {
		change.Apply = hydra.ApplyInstant
	}

	res, err := dc.ChangeScheduleData(ctx, hydra.QueueName(queue), id, change)
	if err != nil {
		return Outcome{}, queueError(err)
	}

	return Outcome{Effect: EffectDataChanged, Revision: res.Revision}, nil
}

// GroupsPerQueue is false: an embedded queue's groups are global.
func (b *QueueBackend) GroupsPerQueue() bool { return false }

func (b *QueueBackend) ChangeGroup(ctx context.Context, _, group, action string, _ Request) (Outcome, error) {
	var (
		n   int
		err error
	)
	switch action {
	case ActionPause:
		n, err = b.q.PauseGroup(ctx, group)
	case ActionResume:
		n, err = b.q.ResumeGroup(ctx, group)
	case ActionCancel:
		n, err = b.q.CancelGroup(ctx, group)
	case ActionDelete:
		n, err = b.q.RemoveGroup(ctx, group)
	default:
		return Outcome{}, invalid("action", fmt.Errorf("unknown %q", action))
	}
	o := Outcome{Effect: EffectGroupChanged, Changed: &n}
	if errors.Is(err, hydra.ErrStaleVersion) {
		// The others changed: say which were left out.
		o.Warning = err.Error()
		return o, nil
	}
	if err != nil {
		return Outcome{}, queueError(err)
	}
	return o, nil
}

func (b *QueueBackend) GroupStats(ctx context.Context, _, group string) (*GroupStats, error) {
	st, err := b.q.GroupStats(ctx, group)
	if err != nil {
		return nil, queueError(err)
	}

	out := &GroupStats{Group: group, Schedules: map[string]int64{}, Jobs: map[string]int64{}}
	for s, n := range st.Schedules {
		out.Schedules[s.String()] = n
	}

	for s, n := range st.Jobs {
		out.Jobs[s.String()] = n
	}

	return out, nil
}

func (b *QueueBackend) GroupMembers(ctx context.Context, _, group string, q ListQuery) (Page[string], error) {
	statuses, err := scheduleStatuses(q.Statuses)
	if err != nil {
		return Page[string]{}, err
	}

	ids, err := b.q.GroupMembers(ctx, hydra.MemberQuery{Group: group, Statuses: statuses, After: q.After, Limit: q.Limit + 1})
	if err != nil {
		return Page[string]{}, queueError(err)
	}

	return pageOf(ids, q.Limit), nil
}

// pageOf cuts ids, listed with one more than limit, to a page.
func pageOf(ids []string, limit int) Page[string] {
	page := Page[string]{Items: ids}
	if len(ids) > limit {
		page.Items = ids[:limit]
		page.Next = ids[limit-1]
	}

	return page
}

func (b *QueueBackend) SubmitJob(ctx context.Context, queue string, spec JobSpec) (*Job, error) {
	data, _, err := dataOf(spec.Data, spec.DataBase64, "")
	if err != nil {
		return nil, err
	}
	if err := hydra.ValidateGroup(spec.Group); err != nil {
		return nil, invalid("group", err)
	}

	if spec.MaxAttempts < 0 {
		return nil, invalid("max_attempts", errors.New("must be positive"))
	}
	// The gateway names the job: a client could otherwise
	// overwrite another's.
	id, err := domain.New()
	if err != nil {
		return nil, err
	}

	job := hydra.NewJob(id.String(), spec.Name, data, maps.Clone(spec.Metadata))
	if spec.RunAt != nil {
		job.RunAt = *spec.RunAt
	}

	job.Priority = spec.Priority
	job.MaxAttempts = spec.MaxAttempts
	job.Group = spec.Group
	job.IdempotencyKey = spec.IdempotencyKey
	if err := b.q.Submit(ctx, hydra.QueueName(queue), job); err != nil {
		return nil, queueError(err)
	}

	job.Queue = hydra.QueueName(queue)
	if job.RunAt.IsZero() {
		job.RunAt = b.now().UTC()
	}

	v := queueJob(&job)
	return &v, nil
}

func (b *QueueBackend) RemoveJob(ctx context.Context, queue, id string) error {
	return queueError(b.q.RemoveJob(ctx, hydra.QueueName(queue), id))
}

func (b *QueueBackend) ListJobs(ctx context.Context, queue string, q JobQuery) ([]Job, error) {
	if q.Schedule != "" {
		// A schedule of another queue is not found.
		if _, err := b.own(ctx, queue, q.Schedule); err != nil {
			return nil, err
		}
	}

	statuses, err := jobStatuses(q.Statuses)
	if err != nil {
		return nil, err
	}

	jobs, err := b.q.ListJobs(ctx, hydra.JobQuery{ScheduleID: q.Schedule, Group: q.Group, Statuses: statuses, Before: q.Before, Limit: q.Limit})
	if err != nil {
		return nil, queueError(err)
	}

	out := make([]Job, 0, len(jobs))
	for _, j := range jobs {
		// A group spans queues: only this queue's jobs.
		if string(j.Queue) == queue {
			out = append(out, queueJob(j))
		}
	}

	return out, nil
}

func (b *QueueBackend) ListDeadLetters(ctx context.Context, queue string) ([]DeadLetter, error) {
	dl, err := b.q.ListDLQ(ctx, hydra.QueueName(queue))
	if err != nil {
		return nil, queueError(err)
	}

	out := make([]DeadLetter, len(dl))
	for i, d := range dl {
		out[i] = DeadLetter{ID: d.ID, Queue: string(d.Queue), Error: d.Error, Attempts: d.Attempts, FailedAt: d.FailedAt}
	}
	return out, nil
}

func (b *QueueBackend) RequeueDeadLetter(ctx context.Context, queue, id string) error {
	// The queue requeues by ID alone: check the job is this
	// queue's first.
	dl, err := b.q.ListDLQ(ctx, hydra.QueueName(queue))
	if err != nil {
		return queueError(err)
	}

	if !slices.ContainsFunc(dl, func(d hydra.DeadLetter) bool { return d.ID == id }) {
		return fmt.Errorf("%w: dead letter %s", ErrNotFound, id)
	}
	return queueError(b.q.RequeueDLQ(ctx, id))
}

// ruleOf builds the rule of an embedded schedule.
func ruleOf(spec RuleSpec, now time.Time) (hydra.ScheduleRule, error) {
	var rule hydra.ScheduleRule
	switch spec.Type {
	case contract.TypeCron:
		rule = hydra.CronRule(spec.Expression)
	case contract.TypeRRule:
		rule = hydra.RRuleRule(spec.Expression)
	case contract.TypeInterval:
		every, err := contract.ParseDuration(spec.Expression)
		if err != nil || every <= 0 {
			return rule, invalid("rule.expression", fmt.Errorf("an interval is a positive ISO 8601 duration, like PT1H: %q", spec.Expression))
		}
		rule = hydra.IntervalRule(every)
	case contract.TypeOnce:
		at, err := time.Parse(time.RFC3339Nano, spec.Expression)
		if err != nil {
			in, derr := contract.ParseDuration(spec.Expression)
			if derr != nil || in < 0 {
				return rule, invalid("rule.expression", fmt.Errorf("once is an RFC 3339 time or an ISO 8601 duration from now: %q", spec.Expression))
			}
			at = now.Add(in)
		}
		rule = hydra.OnceRule(at)
	default:
		return rule, invalid("rule.type", fmt.Errorf("%q: cron, rrule, interval or once", spec.Type))
	}

	if spec.Timezone != "" {
		rule = rule.WithTimezone(spec.Timezone)
	}
	if spec.Start != nil {
		if spec.Type == contract.TypeOnce {
			return rule, invalid("rule.start", errors.New("a once rule fires at its expression"))
		}
		rule = rule.WithStartAt(*spec.Start)
	}
	if spec.End != nil {
		rule = rule.WithEndAt(*spec.End)
	}
	if err := hydra.ValidateRule(rule); err != nil {
		return rule, invalid("rule", err)
	}
	return rule, nil
}

func misfireOf(s string) (hydra.MisfirePolicy, error) {
	switch s {
	case "", contract.MisfireSkip:
		return hydra.MisfireSkip, nil
	case contract.MisfireRunOnce:
		return hydra.MisfireRunOnce, nil
	case contract.MisfireCatchUp:
		return hydra.MisfireCatchUp, nil
	}
	return 0, invalid("misfire", fmt.Errorf("%q: skip, run_once or catch_up", s))
}

func misfireName(p hydra.MisfirePolicy) string {
	switch p {
	case hydra.MisfireRunOnce:
		return contract.MisfireRunOnce
	case hydra.MisfireCatchUp:
		return contract.MisfireCatchUp
	}
	return contract.MisfireSkip
}

var scheduleStatusNames = map[string]hydra.ScheduleStatus{
	"active": hydra.ScheduleActive, "paused": hydra.SchedulePaused, "finished": hydra.ScheduleFinished,
	"cancelled": hydra.ScheduleCancelled,
}

func scheduleStatuses(names []string) ([]hydra.ScheduleStatus, error) {
	var out []hydra.ScheduleStatus
	for _, n := range names {
		st, ok := scheduleStatusNames[n]
		if !ok {
			return nil, invalid("status", fmt.Errorf("%q: active, paused, finished or cancelled", n))
		}
		out = append(out, st)
	}
	return out, nil
}

var jobStatusNames = map[string]hydra.JobStatus{
	"pending": hydra.StatusPending, "processing": hydra.StatusProcessing, "completed": hydra.StatusCompleted,
	"failed": hydra.StatusFailed, "dead_letter": hydra.StatusDeadLetter,
}

func jobStatuses(names []string) ([]hydra.JobStatus, error) {
	var out []hydra.JobStatus
	for _, n := range names {
		st, ok := jobStatusNames[n]
		if !ok {
			return nil, invalid("status", fmt.Errorf("%q: pending, processing, completed, failed or dead_letter", n))
		}
		out = append(out, st)
	}
	return out, nil
}

// ruleSpec shows a stored rule as it is written.
func ruleSpec(r hydra.ScheduleRule) RuleSpec {
	spec := RuleSpec{Type: string(r.Type), Expression: r.Expression, Timezone: r.Timezone, End: r.EndAt}
	switch r.Type {
	case hydra.ScheduleTypeInterval:
		spec.Expression = contract.FormatDuration(time.Duration(r.IntervalNanos))
		spec.Start = r.StartAt
	case hydra.ScheduleTypeOnce:
		if r.StartAt != nil {
			spec.Expression = r.StartAt.UTC().Format(time.RFC3339Nano)
		}
	default:
		spec.Start = r.StartAt
	}

	return spec
}

func queueSchedule(s *hydra.JobSchedule) Schedule {
	meta := maps.Clone(s.Metadata)
	revision := hydra.Revision(s)
	previous := meta[hydra.MetadataPrevious]
	maps.DeleteFunc(meta, func(k, _ string) bool { return strings.HasPrefix(k, "hydra.") })
	if len(meta) == 0 {
		meta = nil
	}

	offset := ""
	if s.Rule.Offset != 0 {
		offset = contract.FormatDuration(s.Rule.Offset)
	}

	return Schedule{
		ID: s.ID, Queue: string(s.Queue), Name: s.Name, Group: s.Group, Status: s.Status.String(), Offset: offset,
		Rule: ruleSpec(s.Rule), Misfire: misfireName(s.MisfirePolicy), Priority: s.Priority,
		MaxJobs: s.MaxJobs, Occurrences: s.GeneratedJobs, NextRunAt: s.NextRunAt, LastRunAt: s.LastRunAt,
		Revision: revision, Previous: previous, Metadata: meta, Version: s.Version,
		CreatedAt: s.CreatedAt, UpdatedAt: s.UpdatedAt,
	}
}

func queueJob(j *hydra.Job) Job {
	v := Job{
		ID: j.ID, Queue: string(j.Queue), Name: j.Name, Group: j.Group, Status: j.Status.String(),
		Attempts: j.Attempts, MaxAttempts: j.MaxAttempts, Priority: j.Priority, RunAt: j.RunAt,
		Metadata: j.Metadata, CreatedAt: j.CreatedAt, UpdatedAt: j.UpdatedAt,
	}

	if j.ScheduleID != nil {
		v.ScheduleID = *j.ScheduleID
	}

	return v
}
