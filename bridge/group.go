package bridge

import (
	"context"
	"fmt"

	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

// groupPage is how many members a change of a group loads and
// saves per round trip.
const groupPage = 500

// groupStatuses are the members a change of a group applies to,
// by action: those it can change.
var groupStatuses = map[string][]domain.ScheduleStatus{
	contract.ActionPause:  {domain.ScheduleActive},
	contract.ActionResume: {domain.SchedulePaused},
	contract.ActionCancel: {domain.ScheduleActive, domain.SchedulePaused, domain.ScheduleFinished},
	contract.ActionDelete: {domain.ScheduleActive, domain.SchedulePaused, domain.ScheduleFinished, domain.ScheduleCancelled},
}

// handleGroup applies a pause, resume, cancel or delete to every
// member of a group, page by page, as that change of each
// member with the message's version: a member changed by a
// newer message keeps that change, and an older change of a
// member that arrives later is stale.
//
// It is safe to redeliver: the members already changed carry
// the message's version, so applying it again skips them. A
// resume applies only to the members the group paused, not
// those paused one by one. The group is the members found when
// it is processed: a schedule created in it later is not
// changed.
func (b *Bridge) handleGroup(ctx context.Context, it item) Result {
	if b.reg == nil {
		b.metrics.StoreErrors.Add(1)
		return Result{Outcome: Retry, Err: fmt.Errorf("bridge: no registry")}
	}

	trace := traceID(it.attrs)
	changed := 0
	for after := ""; ; {
		ids, err := b.reg.Members(ctx, storage.MemberQuery{
			Group: it.key, Statuses: groupStatuses[it.def.Action], After: after, Limit: groupPage,
		})
		if err == nil && len(ids) > 0 {
			var n int
			n, err = b.changeMembers(ctx, it, ids)
			changed += n
		}
		if err != nil {
			b.metrics.StoreErrors.Add(1)
			err = fmt.Errorf("%s group %s: %w", it.def.Action, it.key, err)
			b.log.Error(err, logger.Fields{"group": it.key, "trace_id": trace, "changed": changed})
			return Result{Outcome: Retry, Err: err}
		}
		if len(ids) < groupPage {
			break
		}
		after = ids[len(ids)-1]
	}

	b.metrics.GroupChanges.Add(1)
	b.metrics.GroupMembersChanged.Add(int64(changed))
	b.log.Info("group "+it.def.Action, logger.Fields{
		"group": it.def.Group, "subject": it.subject, "action": it.def.Action,
		"members": changed, "trace_id": trace,
	})

	return Result{Outcome: Ack, Effect: EffectGroupChanged, Changed: changed}
}

// changeMembers applies the change of a group to the members
// ids, and returns how many it changed.
func (b *Bridge) changeMembers(ctx context.Context, group item, ids []string) (int, error) {
	loaded, err := b.reg.Load(ctx, ids)
	if err != nil {
		return 0, fmt.Errorf("load members: %w", err)
	}

	t := &txn{ctx: ctx, bridge: b, states: make(map[string]*keyState, len(loaded))}
	for _, sch := range loaded {
		t.states[sch.ID] = &keyState{orig: sch, cur: sch}
	}
	for i, id := range ids {
		st := t.states[id]
		// Deleted, or moved to another group, since listed.
		if st == nil || st.cur.Group != group.key {
			continue
		}
		if group.def.Action == contract.ActionResume && st.cur.Metadata[metaStateBy] != stateByGroup {
			continue
		}

		member := group
		member.index, member.key = i, id
		t.items = append(t.items, member)
		t.applySafely(member)
	}

	writes, owners := t.writes()
	if len(writes) > 0 {
		errs, err := b.reg.Save(ctx, writes)
		if err != nil {
			return 0, fmt.Errorf("save members: %w", err)
		}
		for w, err := range errs {
			if err == nil {
				continue
			}
			// Changed by a newer message meanwhile: it keeps
			// that change.
			for _, i := range owners[w] {
				delete(t.effects, i)
				b.metrics.DefinitionsStale.Add(1)
			}
		}
	}

	if len(t.deletes) > 0 {
		if err := b.reg.Remove(ctx, t.deletes); err != nil {
			// The tombstones are saved; leftover revisions only
			// wait for the history purge.
			b.metrics.StoreErrors.Add(1)
			b.log.Error(fmt.Errorf("delete revisions: %w", err), logger.Fields{"schedules": len(t.deletes)})
		}
	}

	return len(t.effects), nil
}
