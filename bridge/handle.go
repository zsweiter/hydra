package bridge

import (
	"context"

	"encoding/json"
	"errors"
	"fmt"

	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"

	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage"
)

// Schedule metadata keys. Every revision of a schedule keeps
// the headers and target to publish with, who made it (trace
// id), its number, a fingerprint to recognise repeats, and the
// ID of the revision it replaced, so the history of a
// recurrenceid can be followed back.
const (
	metaHeader       = "bridge.headers" // see encodeTemplate
	metaTarget       = "bridge.target"
	metaID           = "bridge.id"
	metaOffset       = "bridge.offset"
	metaJitter       = "bridge.jitter"
	metaRevision     = "bridge.revision"
	metaFingerprint  = "bridge.fingerprint"
	metaTrace        = "bridge.trace_id"
	metaPrevious     = "bridge.previous"
	metaSupersededBy = "bridge.superseded_by"
	metaSupersededAt = "bridge.superseded_at"
	metaStateTrace   = "bridge.state_trace_id"
	metaStateAction  = "bridge.state_action"
	metaStateAt      = "bridge.state_at"
	metaDeleted      = "bridge.deleted"
	metaDataAction   = "bridge.data_action"
	metaRestored     = "bridge.restored"
)

// Outcome tells an adapter what to do with a message.
type Outcome int

const (
	// Ack: processed, or ignored on purpose.
	Ack Outcome = iota

	// Discard: it breaks the contract; redelivering will not
	// help (JetStream Term).
	Discard

	// Retry: it could not be processed now; redeliver it later
	// (JetStream Nak with delay).
	Retry
)

// Result is the outcome of one message.
type Result struct {
	Outcome Outcome
	Err     error
}

// ErrConflict reports a create for a recurrenceid in use by a
// live schedule with a different definition: the producer must
// send a replace.
var ErrConflict = fmt.Errorf("%w: recurrenceid in use by a different definition (send %s=%s to change it)",
	contract.ErrInvalid, contract.AttrAction, contract.ActionReplace)

// ErrUnknownSchedule reports a state change for a schedule that
// does not exist.
var ErrUnknownSchedule = fmt.Errorf("%w: unknown schedule", contract.ErrInvalid)

// unknownGrace is how long a state change for a schedule not
// found is retried rather than discarded: another instance may
// be processing the create sent just before it.
const unknownGrace = 30 * time.Second

// hasRecurrence reports whether attrs carry a recurrence: the
// mark of a definition. Anything else is ignored, occurrences
// included (they never carry one).
func hasRecurrence(attrs map[string]string) bool {
	for name := range attrs {
		if strings.HasPrefix(name, contract.RecurrencePrefix) {
			return true
		}
	}

	return false
}

// Handle processes a batch of inbound messages and returns one
// result per message. Definitions are read, and every schedule
// they change is written in a single Registry.Save; adapters
// acknowledge the messages only after Handle returns, so a
// definition is acknowledged once it is durable.
//
// Messages without recurrence attributes are acknowledged and
// ignored.
func (b *Bridge) Handle(ctx context.Context, msgs []Message) []Result {
	results := make([]Result, len(msgs))

	t := &txn{ctx: ctx, bridge: b, states: map[string]*keyState{}}
	var keys []string
	for i, msg := range msgs {
		it, res, ok := b.read(i, msg)
		if !ok {
			results[i] = res
			continue
		}
		if _, ok := t.states[it.key]; !ok {
			t.states[it.key] = &keyState{}
			keys = append(keys, it.key)
		}
		t.items = append(t.items, it)
	}
	if len(t.items) == 0 {
		return results
	}

	retryAll := func(err error) []Result {
		b.metrics.StoreErrors.Add(1)
		b.log.Error(err, logger.Fields{"messages": len(t.items)})
		for _, it := range t.items {
			results[it.index] = Result{Outcome: Retry, Err: err}
		}
		return results
	}
	if b.reg == nil {
		return retryAll(errors.New("bridge: no registry"))
	}

	loaded, err := b.reg.Load(ctx, keys)
	if err != nil {
		return retryAll(fmt.Errorf("load schedules: %w", err))
	}
	for _, sch := range loaded {
		if st := t.states[sch.ID]; st != nil {
			st.orig, st.cur = sch, sch
		}
	}

	for _, it := range t.items {
		results[it.index] = t.applySafely(it)
	}

	writes, owners := t.writes()
	if len(writes) > 0 {
		errs, err := b.reg.Save(ctx, writes)
		if err != nil {
			return retryAll(fmt.Errorf("save schedules: %w", err))
		}
		for w, err := range errs {
			if !errors.Is(err, storage.ErrStaleVersion) {
				continue
			}
			// A newer change was saved meanwhile (another
			// instance): these changes lost, as they would have
			// processed in order.
			for _, i := range owners[w] {
				delete(t.effects, i)
				b.metrics.DefinitionsStale.Add(1)
			}
		}
	}

	if len(t.deletes) > 0 {
		// The tombstone is saved; leftover revisions would only
		// wait for the history purge.
		if err := b.reg.Delete(ctx, t.deletes); err != nil {
			b.metrics.StoreErrors.Add(1)
			b.log.Error(fmt.Errorf("delete revisions: %w", err), logger.Fields{"schedules": len(t.deletes)})
		}
	}

	for _, it := range t.items {
		if e, ok := t.effects[it.index]; ok {
			b.count(e, it)
		}
	}
	return results
}

// read parses one inbound message into an item. It reports
// false with the message's result when there is nothing to
// apply: no recurrence (ignored), or a definition breaking the
// contract (discarded). A panic while reading discards the
// message instead of crashing the process on every redelivery.
func (b *Bridge) read(i int, msg Message) (it item, res Result, ok bool) {
	defer func() {
		if p := recover(); p != nil {
			res, ok = b.discard(msg, fmt.Errorf("%w: %v", contract.ErrInvalid, p)), false
		}
	}()

	attrs := b.Attributes(msg.Header)
	if !hasRecurrence(attrs) {
		b.metrics.MessagesIgnored.Add(1)
		b.log.Debug("ignoring message without recurrence", logger.Fields{"subject": msg.Subject, "id": msg.ID})
		return it, Result{Outcome: Ack}, false
	}

	subject, found := b.Subject(msg.Subject)
	if !found {
		return it, b.discard(msg, fmt.Errorf("%w: definitions are published under %q, not on %s", contract.ErrInvalid, b.prefix, msg.Subject)), false
	}
	// "|" joins subject and id into the schedule's key: a
	// subject carrying it would collide with another schedule's
	// key and let one schedule shadow another.
	if strings.Contains(subject, "|") {
		return it, b.discard(msg, fmt.Errorf("%w: subject %s must not contain '|'", contract.ErrInvalid, msg.Subject)), false
	}
	// A body the broker would not take back: it enters, its
	// occurrence never publishes, and the schedule retries
	// forever. Discard it here instead.
	if b.maxData > 0 && len(msg.Data) > b.maxData {
		return it, b.discard(msg, fmt.Errorf("%w: the body is %d bytes, over the %d maximum (MAX_DATA)", contract.ErrInvalid, len(msg.Data), b.maxData)), false
	}
	def, err := contract.ParseDefinition(attrs)
	if err == nil && b.prefix != "" && strings.HasPrefix(def.Target, b.prefix) {
		// Occurrences there would come back as definitions.
		err = fmt.Errorf("%w: %s %s is under the definitions prefix %q", contract.ErrInvalid, contract.AttrTarget, def.Target, b.prefix)
	}
	if err == nil && def.Target != "" {
		// A target the broker would reject turns the schedule
		// into poison: it fires, the publish fails, and it
		// retries forever without advancing.
		err = checkTarget(def.Target)
	}
	if err == nil && def.Action == contract.ActionPatch {
		// patch is the only action that reads data: RFC 7386,
		// so its body must be JSON. Everything else is opaque.
		err = checkBody(msg.Data)
	}
	if err != nil {
		return it, b.discard(msg, err), false
	}
	return item{index: i, msg: msg, subject: subject, def: def, attrs: attrs, key: ScheduleKey(subject, def.ID)}, Result{}, true
}

// applySafely is apply, discarding the message if it panics.
func (t *txn) applySafely(it item) (res Result) {
	st := t.states[it.key]
	before := st.cur
	defer func() {
		if p := recover(); p != nil {
			st.cur = before
			res = t.bridge.discard(it.msg, fmt.Errorf("%w: %v", contract.ErrInvalid, p))
		}
	}()
	return t.apply(it)
}

func (b *Bridge) discard(msg Message, err error) Result {
	b.metrics.DefinitionsInvalid.Add(1)
	b.log.Warn("discarding invalid definition", logger.Fields{"subject": msg.Subject, "id": msg.ID, "error": err.Error()})
	return Result{Outcome: Discard, Err: err}
}

// checkTarget reports whether target is publishable as a
// subject: whitespace-free, control-character-free, and without
// wildcards or empty tokens. Whitespace breaks every broker
// (and lets a target carry injected headers); wildcards never
// name a literal subject (a JetStream publish on one has no
// stream and fails forever, a poison schedule); an empty token
// is not a subject.
func checkTarget(target string) error {
	if strings.ContainsAny(target, "*>") {
		return fmt.Errorf("%w: %s %q: wildcards cannot be published", contract.ErrInvalid, contract.AttrTarget, target)
	}
	for _, r := range target {
		if r <= ' ' || r == 0x7f {
			return fmt.Errorf("%w: %s %q: whitespace and control characters are not publishable", contract.ErrInvalid, contract.AttrTarget, target)
		}
	}
	for _, token := range strings.Split(target, ".") {
		if token == "" {
			return fmt.Errorf("%w: %s %q: empty subject token", contract.ErrInvalid, contract.AttrTarget, target)
		}
	}
	return nil
}

// checkBody requires a patch's body to be JSON: patch merges
// JSON (RFC 7386), so anything else could never apply. Every
// other action's body is opaque: hydra stores and republishes
// it byte for byte without reading it, whatever its format
// (JSON, Protobuf, Avro...). A stored body that is not JSON
// fails the patch itself, in changeData.
func checkBody(data []byte) error {
	if !json.Valid(data) {
		return fmt.Errorf("%w: the body of %s=%s must be a JSON Merge Patch", contract.ErrInvalid, contract.AttrAction, contract.ActionPatch)
	}
	return nil
}

// effect is what a message changed, counted once it is saved.
type effect struct {
	name     string
	revision int
	trace    string
}

func (b *Bridge) count(e effect, it item) {
	fields := logger.Fields{"id": it.key, "trace_id": e.trace}
	switch e.name {
	case "registered":
		b.metrics.DefinitionsRegistered.Add(1)
		if e.revision > 1 {
			b.metrics.DefinitionsReplaced.Add(1)
		}
		fields["revision"] = e.revision
	case "duplicate":
		b.metrics.DefinitionsDuplicate.Add(1)
	case contract.ActionPause:
		b.metrics.DefinitionsPaused.Add(1)
	case contract.ActionResume:
		b.metrics.DefinitionsResumed.Add(1)
	case contract.ActionCancel:
		b.metrics.DefinitionsCancelled.Add(1)
	case contract.ActionDelete:
		b.metrics.DefinitionsDeleted.Add(1)
	case contract.ActionPut, contract.ActionPatch, contract.ActionRollback:
		b.metrics.DataChanges.Add(1)
		fields["revision"] = e.revision
	}
	b.log.Debug("definition "+e.name, fields)
}

type item struct {
	index   int
	msg     Message
	subject string // msg.Subject without the prefix
	def     *contract.Definition
	attrs   map[string]string
	key     string
}

// keyState is a schedule as the batch changes it: orig as
// stored, cur after the messages applied so far.
type keyState struct {
	orig, cur *domain.JobSchedule
	dirty     bool
	owners    []int // messages whose change is in cur
	// firstFrom, when set and before now, is where cur's first
	// occurrence is looked for from instead of now (see
	// firstFrom).
	firstFrom time.Time
}

// txn applies a batch of changes in memory, in order, and
// collects the writes.
type txn struct {
	ctx      context.Context
	bridge   *Bridge
	states   map[string]*keyState
	items    []item
	archives []*domain.JobSchedule
	deletes  []string
	effects  map[int]effect
}

// writes returns the schedules to save: archived revisions
// first, then the final state of every changed schedule, and
// for each write the messages it carries.
func (t *txn) writes() ([]*domain.JobSchedule, [][]int) {
	writes := slices.Clone(t.archives)
	owners := make([][]int, len(writes))
	now := t.bridge.now()
	for _, it := range t.items {
		st := t.states[it.key]
		if !st.dirty {
			continue
		}
		st.dirty = false
		live := st.cur
		from := now
		if !st.firstFrom.IsZero() && st.firstFrom.Before(now) {
			from = st.firstFrom
		}
		if err := scheduling.Prepare(live, st.orig, from); err != nil {
			// Built from a rule validated in apply: unreachable.
			t.bridge.log.Error(fmt.Errorf("prepare %s: %w", it.key, err))
			continue
		}
		writes = append(writes, live)
		owners = append(owners, st.owners)
	}
	return writes, owners
}

func (t *txn) done(it item, st *keyState, e effect) Result {
	st.dirty = true
	st.owners = append(st.owners, it.index)
	if t.effects == nil {
		t.effects = map[int]effect{}
	}
	t.effects[it.index] = e
	return Result{Outcome: Ack}
}

// apply applies one message to the state of its schedule.
func (t *txn) apply(it item) Result {
	b := t.bridge
	st := t.states[it.key]
	cur := st.cur

	if cur != nil && it.msg.Version > 0 && cur.Version >= it.msg.Version {
		b.metrics.DefinitionsStale.Add(1)
		b.log.Debug("ignoring stale definition", logger.Fields{"id": it.key, "version": it.msg.Version})
		return Result{Outcome: Ack}
	}

	trace := traceID(it.attrs)
	if it.def.ChangesState() {
		return t.changeState(it, st, trace)
	}
	if it.def.ChangesData() {
		return t.changeData(it, st, trace)
	}

	fp := fingerprint(it.attrs, it.target(), it.msg.Data)
	if cur != nil && cur.Status != domain.ScheduleCancelled && cur.Metadata[metaFingerprint] == fp {
		// The same definition again: a producer retry or a
		// redelivery. Only the version moves, so an older change
		// processed after this one stays stale. Recognised
		// before building anything: redeliveries are cheap.
		if it.msg.Version > cur.Version {
			next := clone(cur)
			next.Version = it.msg.Version
			st.cur = next
			return t.done(it, st, effect{name: "duplicate", trace: trace})
		}
		b.metrics.DefinitionsDuplicate.Add(1)
		return Result{Outcome: Ack}
	}

	sch, err := b.build(it, trace, fp)
	if err != nil {
		return b.discard(it.msg, err)
	}

	revision := 1
	switch {
	case cur == nil:

	case cur.Status == domain.ScheduleCancelled:
		// A cancelled or deleted schedule is defined anew.
		revision = Revision(cur) + 1
		if !isTombstone(cur) {
			sch.Metadata[metaPrevious] = t.archive(cur, trace)
		}

	case it.def.Action == contract.ActionCreate && cur.Status != domain.ScheduleFinished:
		// A live schedule cannot be overwritten by a create; one
		// that ended can be defined anew.
		b.metrics.DefinitionsConflict.Add(1)
		b.log.Warn("rejecting create of a live schedule", logger.Fields{"id": it.key, "trace_id": trace})
		return Result{Outcome: Discard, Err: fmt.Errorf("%w: %s", ErrConflict, it.key)}

	default:
		revision = Revision(cur) + 1
		sch.Metadata[metaPrevious] = t.archive(cur, trace)
	}

	sch.Metadata[metaRevision] = strconv.Itoa(revision)
	st.cur = sch
	st.firstFrom = firstFrom(it, sch)
	return t.done(it, st, effect{name: "registered", revision: revision, trace: trace})
}
