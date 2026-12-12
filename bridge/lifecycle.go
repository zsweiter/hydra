package bridge

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/scheduling"
)

// archive keeps a copy of the current revision of a schedule
// before it is replaced, and returns its ID. The ID derives from
// the revision, so archiving again (a redelivery) overwrites the
// same copy.
func (t *txn) archive(cur *domain.JobSchedule, trace string) string {
	old := clone(cur)
	old.ID = revisionID(cur.ID, Revision(cur))
	old.Metadata[metaSupersededBy] = trace
	old.Metadata[metaSupersededAt] = t.bridge.now().UTC().Format(time.RFC3339Nano)
	old.Status = domain.ScheduleArchived
	old.NextRunAt = nil
	old.Version = 0
	// A revision is history, not a member of the group (its
	// recurrencegroup stays in the metadata, see GroupName).
	old.Group = ""
	t.archives = append(t.archives, old)
	return old.ID
}

// changeState applies pause, resume, cancel and delete.
func (t *txn) changeState(it item, st *keyState, trace string) Result {
	b := t.bridge
	cur := st.cur
	action := it.def.Action

	if action == contract.ActionDelete {
		// Archived revisions are numbered 1 .. current-1.
		if cur != nil {
			for r := 1; r < Revision(cur); r++ {
				t.deletes = append(t.deletes, revisionID(it.key, r))
			}
		}
		st.cur = tombstone(it, cur, trace, action, b.now())
		return t.done(it, st, effect{name: action, trace: trace})
	}

	if cur == nil || isTombstone(cur) {
		if action == contract.ActionCancel {
			// A cancel can be processed before the definition it
			// cancels; the tombstone's version rejects it later.
			st.cur = tombstone(it, cur, trace, action, b.now())
			return t.done(it, st, effect{name: action, trace: trace})
		}
		return b.unknown(it)
	}

	next := clone(cur)
	switch action {
	case contract.ActionPause:
		if cur.Status != domain.ScheduleActive {
			return Result{Outcome: Ack, Effect: EffectUnchanged}
		}
		next.Status = domain.SchedulePaused

	case contract.ActionResume:
		if cur.Status != domain.SchedulePaused {
			return Result{Outcome: Ack, Effect: EffectUnchanged}
		}
		// Continue after now: occurrences due while paused are
		// skipped, whatever the misfire policy.
		if err := scheduling.Resume(next, b.now()); err != nil {
			return b.discard(it.msg, err)
		}

	case contract.ActionCancel:
		if cur.Status == domain.ScheduleCancelled {
			return Result{Outcome: Ack, Effect: EffectUnchanged}
		}
		next.Status = domain.ScheduleCancelled
	}

	next.Version = it.msg.Version
	next.Metadata[metaStateAction] = action
	next.Metadata[metaStateTrace] = trace
	next.Metadata[metaStateAt] = b.now().UTC().Format(time.RFC3339Nano)
	if it.groupOp {
		next.Metadata[metaStateBy] = stateByGroup
	} else {
		delete(next.Metadata, metaStateBy)
	}

	st.cur = next
	return t.done(it, st, effect{name: action, trace: trace})
}

// unknown is the result of a change of a schedule not found:
// redelivered for a while, as another instance may be
// processing the create sent just before it, then discarded.
func (b *Bridge) unknown(it item) Result {
	action := it.def.Action
	if !it.msg.Time.IsZero() && b.now().Sub(it.msg.Time) < unknownGrace {
		b.log.Debug("schedule not found yet, redelivering", logger.Fields{"id": it.key, "action": action})
		// The error wraps ErrUnknownSchedule: a synchronous
		// caller (the HTTP gateway) reports it at once.
		return Result{Outcome: Retry, Err: fmt.Errorf("%w %s (%s): not found yet", ErrUnknownSchedule, it.key, action)}
	}

	b.metrics.DefinitionsUnknown.Add(1)
	b.log.Warn("discarding change of unknown schedule", logger.Fields{"id": it.key, "action": action})
	return Result{Outcome: Discard, Err: fmt.Errorf("%w %s (%s)", ErrUnknownSchedule, it.key, action)}
}

// tombstone is a cancelled record without rule or payload: its
// version rejects a definition older than the cancel or delete
// processed after it (another instance, a redelivery), instead
// of reviving the schedule.
func tombstone(it item, cur *domain.JobSchedule, trace, action string, now time.Time) *domain.JobSchedule {
	meta := map[string]string{
		metaStateAction: action,
		metaStateTrace:  trace,
		metaStateAt:     now.UTC().Format(time.RFC3339Nano),
	}
	if cur != nil {
		meta[metaRevision] = strconv.Itoa(Revision(cur))
		if action != contract.ActionDelete {
			meta[metaPrevious] = cur.Metadata[metaPrevious]
		}
	}
	if action == contract.ActionDelete {
		meta[metaDeleted] = "true"
	}

	return &domain.JobSchedule{
		ID:       it.key,
		Name:     it.subject,
		Status:   domain.ScheduleCancelled,
		Version:  it.msg.Version,
		Metadata: meta,
	}
}

// isTombstone reports a record kept only for its version: a
// cancel of a schedule never defined, or a deleted one.
func isTombstone(sch *domain.JobSchedule) bool {
	return sch.Rule.Type == "" || sch.Metadata[metaDeleted] == "true"
}

// Revision returns the revision number of a schedule stored by
// the bridge (1 for the first definition).
func Revision(sch *domain.JobSchedule) int {
	n, err := strconv.Atoi(sch.Metadata[metaRevision])
	if err != nil || n < 1 {
		return 1
	}
	return n
}

// PreviousRevision returns the ID of the archived revision a
// schedule replaced, or "".
func PreviousRevision(sch *domain.JobSchedule) string {
	return sch.Metadata[metaPrevious]
}

// TraceID returns the trace id of the change that made the
// schedule's current revision.
func TraceID(sch *domain.JobSchedule) string {
	return sch.Metadata[metaTrace]
}

// Lifecycle returns what the bridge recorded about the last
// pause, resume, cancel or delete of a schedule (state_action,
// state_trace_id, state_at, and state_by "group" when its group
// made it) and, for an archived revision, what
// replaced it (superseded_by, superseded_at). Absent fields are
// left out.
func Lifecycle(sch *domain.JobSchedule) map[string]string {
	out := make(map[string]string, 6)
	for _, k := range []string{metaStateAction, metaStateTrace, metaStateAt, metaStateBy, metaSupersededBy, metaSupersededAt} {
		if v, ok := sch.Metadata[k]; ok {
			out[strings.TrimPrefix(k, "bridge.")] = v
		}
	}
	return out
}
