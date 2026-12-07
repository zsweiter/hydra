package bridge

import (
	"bytes"
	"fmt"
	"strconv"

	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/mergepatch"
)

// ErrRevisionNotFound reports a rollback to a revision that is
// not kept: never made, or purged with the history
// (HISTORY_TTL).
var ErrRevisionNotFound = fmt.Errorf("%w: revision not found", contract.ErrInvalid)

// ErrScheduleEnded reports a data change of a schedule that
// will not fire again: finished or cancelled.
var ErrScheduleEnded = fmt.Errorf("%w: schedule ended", contract.ErrInvalid)

// changeData applies put, patch and rollback: a new revision
// with the new data and everything else as it was (rule,
// progress, headers, state). The current revision is archived,
// so a rollback can restore it.
//
// Occurrences not published yet carry the new data, those
// already published stay as they were: hydra holds no more
// than the next occurrence of a schedule (or the slice of a
// catch-up), built when it is due.
func (t *txn) changeData(it item, st *keyState, trace string) Result {
	b := t.bridge
	cur := st.cur
	action := it.def.Action

	if cur == nil || isTombstone(cur) {
		return b.unknown(it)
	}
	if cur.Status == domain.ScheduleFinished || cur.Status == domain.ScheduleCancelled {
		return b.discard(it.msg, fmt.Errorf("%w: %s %s is %s", ErrScheduleEnded, action, it.key, cur.Status))
	}

	data, res, ok := t.newData(it, cur)
	if !ok {
		return res
	}

	if bytes.Equal(data, cur.Data) {
		// Nothing changes (a put of the same data, a patch
		// already applied): no revision, only the version moves,
		// as for a duplicate definition.
		next := clone(cur)
		next.Version = it.msg.Version
		st.cur = next
		return t.done(it, st, effect{name: "duplicate", trace: trace})
	}

	revision := Revision(cur) + 1
	next := clone(cur)
	next.Data = data
	next.Version = it.msg.Version
	next.Metadata[metaPrevious] = t.archive(cur, trace)
	next.Metadata[metaRevision] = strconv.Itoa(revision)
	next.Metadata[metaTrace] = trace
	next.Metadata[metaDataAction] = action
	delete(next.Metadata, metaRestored)
	if action == contract.ActionRollback {
		next.Metadata[metaRestored] = strconv.Itoa(t.rollbackTo(it, cur))
	}
	// The fingerprint was the definition's; with other data, a
	// replace sending that definition again must apply.
	delete(next.Metadata, metaFingerprint)

	st.cur = next
	return t.done(it, st, effect{name: action, revision: revision, trace: trace})
}

// newData computes the data a change leaves, or the result of a
// change that cannot apply.
func (t *txn) newData(it item, cur *domain.JobSchedule) ([]byte, Result, bool) {
	b := t.bridge
	switch it.def.Action {
	case contract.ActionPut:
		return it.msg.Data, Result{}, true

	case contract.ActionPatch:
		data, err := mergepatch.Apply(cur.Data, it.msg.Data)
		if err != nil {
			return nil, b.discard(it.msg, fmt.Errorf("%w: %s %s: %v", contract.ErrInvalid, it.def.Action, it.key, err)), false
		}

		return data, Result{}, true

	default: // rollback
		to := t.rollbackTo(it, cur)
		if to < 1 || to >= Revision(cur) {
			return nil, b.discard(it.msg, fmt.Errorf("%w: %s %s to revision %d: the current is %d", ErrRevisionNotFound, it.def.Action, it.key, to, Revision(cur))), false
		}

		id := revisionID(it.key, to)
		found, err := b.reg.Load(t.ctx, []string{id})
		if err != nil {
			b.metrics.StoreErrors.Add(1)
			b.log.Error(fmt.Errorf("load revision %s: %w", id, err))
			return nil, Result{Outcome: Retry, Err: err}, false
		}

		for _, old := range found {
			if old.ID == id {
				return old.Data, Result{}, true
			}
		}

		// Archived in this batch, not saved yet.
		for _, old := range t.archives {
			if old.ID == id {
				return old.Data, Result{}, true
			}
		}

		return nil, b.discard(it.msg, fmt.Errorf("%w: %s (purged after the history retention?)", ErrRevisionNotFound, id)), false
	}
}

// rollbackTo is the revision a rollback restores.
func (t *txn) rollbackTo(it item, cur *domain.JobSchedule) int {
	if it.def.Revision > 0 {
		return it.def.Revision
	}
	return Revision(cur) - 1
}

// DataChange returns what the last data change of a schedule
// was (put, patch or rollback) and, for a rollback, the
// revision it restored; empty when its data is the
// definition's.
func DataChange(sch *domain.JobSchedule) (action string, restored int) {
	restored, _ = strconv.Atoi(sch.Metadata[metaRestored])
	return sch.Metadata[metaDataAction], restored
}
