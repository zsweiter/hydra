package bridge

import (
	"errors"
	"testing"
	"time"

	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"
)

const chargeKey = "payments.charge|sub-1"

func charge(version int64, rec map[string]string, data string) Message {
	all := map[string]string{"id": "sub-1"}
	for k, v := range rec {
		all[k] = v
	}
	return msg("payments.charge", version, all, data)
}

func hourly(version int64, data string) Message {
	return charge(version, map[string]string{"type": "interval", "rule": "PT1H"}, data)
}

func TestPutChangesOnlyTheData(t *testing.T) {
	h := newHarness(t)
	h.ok(t, hourly(1, `{"amount":100}`))
	before := h.schedule(t, chargeKey)

	h.ok(t, charge(2, map[string]string{"action": "put"}, `{"amount":200}`))

	sch := h.schedule(t, chargeKey)
	if string(sch.Data) != `{"amount":200}` || Revision(sch) != 2 {
		t.Fatalf("data %s revision %d, want the new data in revision 2", sch.Data, Revision(sch))
	}
	if !sch.NextRunAt.Equal(*before.NextRunAt) || sch.Rule.IntervalMs != before.Rule.IntervalMs ||
		sch.Metadata[metaHeader] != before.Metadata[metaHeader] || sch.Status != domain.ScheduleActive {
		t.Fatalf("rule, progress or headers changed: %+v, was %+v", sch, before)
	}
	if action, _ := DataChange(sch); action != contract.ActionPut {
		t.Fatalf("data action %q, want put", action)
	}
	old := h.schedule(t, PreviousRevision(sch))
	if old.ID != chargeKey+"#1" || string(old.Data) != `{"amount":100}` || old.Status != domain.ScheduleArchived {
		t.Fatalf("archived %s %s %s, want revision 1 with the old data", old.ID, old.Data, old.Status)
	}
}

func TestPatchMergesJSON(t *testing.T) {
	h := newHarness(t)
	h.ok(t, hourly(1, `{"amount":100,"customer":{"phone":"1","email":"a@x"}}`))

	h.ok(t, charge(2, map[string]string{"action": "patch"}, `{"customer":{"phone":"2","email":null},"plan":"pro"}`))

	if got := string(h.schedule(t, chargeKey).Data); got != `{"amount":100,"customer":{"phone":"2"},"plan":"pro"}` {
		t.Fatalf("data %s", got)
	}
}

func TestPatchNeedsJSON(t *testing.T) {
	// The data of other actions is opaque and is never read; a
	// patch is the one action that reads it: RFC 7386, both the
	// patch body and the stored data must be JSON.
	h := newHarness(t)
	h.ok(t, hourly(1, "\x08\x96\x01"))

	res := h.handle(t, charge(2, map[string]string{"action": "patch"}, `{"plan":"pro"}`))
	if res[0].Outcome != Discard || !errors.Is(res[0].Err, contract.ErrInvalid) {
		t.Fatalf("outcome %v err %v, want discarded", res[0].Outcome, res[0].Err)
	}
	if sch := h.schedule(t, chargeKey); string(sch.Data) != "\x08\x96\x01" || Revision(sch) != 1 {
		t.Fatalf("schedule changed: %q revision %d", sch.Data, Revision(sch))
	}

	// The patch body itself must be JSON too.
	h.ok(t, charge(3, map[string]string{"action": "put"}, `{"amount":100}`))
	res = h.handle(t, charge(4, map[string]string{"action": "patch"}, "\x08\x96\x01"))
	if res[0].Outcome != Discard || !errors.Is(res[0].Err, contract.ErrInvalid) {
		t.Fatalf("outcome %v err %v, want discarded", res[0].Outcome, res[0].Err)
	}
	if sch := h.schedule(t, chargeKey); string(sch.Data) != `{"amount":100}` || Revision(sch) != 2 {
		t.Fatalf("schedule changed: %q revision %d", sch.Data, Revision(sch))
	}
}

func TestRollbackRestoresData(t *testing.T) {
	h := newHarness(t)
	h.ok(t, hourly(1, `{"v":1}`))
	h.ok(t, charge(2, map[string]string{"action": "put"}, `{"v":2}`))
	h.ok(t, charge(3, map[string]string{"action": "put"}, `{"v":3}`))

	// Default: the revision before the current.
	h.ok(t, charge(4, map[string]string{"action": "rollback"}, ""))
	sch := h.schedule(t, chargeKey)
	if string(sch.Data) != `{"v":2}` || Revision(sch) != 4 {
		t.Fatalf("data %s revision %d, want revision 2's data in revision 4", sch.Data, Revision(sch))
	}
	if action, restored := DataChange(sch); action != contract.ActionRollback || restored != 2 {
		t.Fatalf("data change %s %d, want rollback of 2", action, restored)
	}

	// Any revision kept, the rollback itself is history.
	h.ok(t, charge(5, map[string]string{"action": "rollback", "revision": "1"}, ""))
	if sch := h.schedule(t, chargeKey); string(sch.Data) != `{"v":1}` || Revision(sch) != 5 {
		t.Fatalf("data %s revision %d, want revision 1's data in revision 5", sch.Data, Revision(sch))
	}
	if old := h.schedule(t, chargeKey+"#4"); string(old.Data) != `{"v":2}` {
		t.Fatalf("revision 4 archived with %s", old.Data)
	}
}

func TestRollbackToMissingRevision(t *testing.T) {
	h := newHarness(t)
	h.ok(t, hourly(1, `{"v":1}`))

	for _, rec := range []map[string]string{
		{"action": "rollback"},                  // no revision before the first
		{"action": "rollback", "revision": "1"}, // the current one
		{"action": "rollback", "revision": "7"}, // never made
	} {
		res := h.handle(t, charge(2, rec, ""))
		if res[0].Outcome != Discard || !errors.Is(res[0].Err, ErrRevisionNotFound) {
			t.Fatalf("%v: outcome %v err %v, want ErrRevisionNotFound", rec, res[0].Outcome, res[0].Err)
		}
	}

	// Archived, then purged with the history.
	h.ok(t, charge(2, map[string]string{"action": "put"}, `{"v":2}`))
	if err := h.svc.Remove(t.Context(), []string{chargeKey + "#1"}); err != nil {
		t.Fatal(err)
	}
	res := h.handle(t, charge(3, map[string]string{"action": "rollback"}, ""))
	if res[0].Outcome != Discard || !errors.Is(res[0].Err, ErrRevisionNotFound) {
		t.Fatalf("purged: outcome %v err %v, want ErrRevisionNotFound", res[0].Outcome, res[0].Err)
	}
}

func TestDataChangeRejectsRule(t *testing.T) {
	h := newHarness(t)
	h.ok(t, hourly(1, `{"v":1}`))

	res := h.handle(t, charge(2, map[string]string{"action": "put", "type": "interval", "rule": "PT1M"}, `{"v":2}`))
	if res[0].Outcome != Discard || !errors.Is(res[0].Err, contract.ErrInvalid) {
		t.Fatalf("outcome %v err %v, want discarded", res[0].Outcome, res[0].Err)
	}
	res = h.handle(t, charge(2, map[string]string{"action": "put", "revision": "1"}, `{"v":2}`))
	if res[0].Outcome != Discard {
		t.Fatalf("revision on a put: outcome %v, want discarded", res[0].Outcome)
	}
}

func TestDataChangeOfUnknownOrEnded(t *testing.T) {
	h := newHarness(t)

	// Not found yet: another instance may hold the create.
	m := charge(1, map[string]string{"action": "put"}, `{"v":2}`)
	m.Time = time.Now()
	if res := h.handle(t, m); res[0].Outcome != Retry {
		t.Fatalf("recent: outcome %v, want retry", res[0].Outcome)
	}
	m.Time = time.Now().Add(-time.Hour)
	if res := h.handle(t, m); res[0].Outcome != Discard || !errors.Is(res[0].Err, ErrUnknownSchedule) {
		t.Fatalf("old: outcome %v err %v, want ErrUnknownSchedule", res[0].Outcome, res[0].Err)
	}

	h.ok(t, hourly(2, `{"v":1}`), charge(3, map[string]string{"action": "cancel"}, ""))
	res := h.handle(t, charge(4, map[string]string{"action": "put"}, `{"v":2}`))
	if res[0].Outcome != Discard || !errors.Is(res[0].Err, ErrScheduleEnded) {
		t.Fatalf("cancelled: outcome %v err %v, want ErrScheduleEnded", res[0].Outcome, res[0].Err)
	}
}

func TestDataChangeKeepsPausedState(t *testing.T) {
	h := newHarness(t)
	h.ok(t, hourly(1, `{"v":1}`), charge(2, map[string]string{"action": "pause"}, ""))
	h.ok(t, charge(3, map[string]string{"action": "put"}, `{"v":2}`))

	if sch := h.schedule(t, chargeKey); sch.Status != domain.SchedulePaused || string(sch.Data) != `{"v":2}` {
		t.Fatalf("status %s data %s, want paused with the new data", sch.Status, sch.Data)
	}
}

func TestDataChangeIdempotent(t *testing.T) {
	h := newHarness(t)
	h.ok(t, hourly(1, `{"v":1}`))
	put := charge(2, map[string]string{"action": "put"}, `{"v":2}`)
	h.ok(t, put)
	h.ok(t, put) // redelivered: stale
	h.ok(t, charge(3, map[string]string{"action": "put"}, `{"v":2}`))
	h.ok(t, charge(4, map[string]string{"action": "patch"}, `{"v":2}`))

	if sch := h.schedule(t, chargeKey); Revision(sch) != 2 || sch.Version != 4 {
		t.Fatalf("revision %d version %d, want revision 2 (nothing changed) at version 4", Revision(sch), sch.Version)
	}

	// Older than the stored change: ignored.
	h.ok(t, charge(3, map[string]string{"action": "put"}, `{"v":9}`))
	if sch := h.schedule(t, chargeKey); string(sch.Data) != `{"v":2}` {
		t.Fatalf("stale put applied: %s", sch.Data)
	}
}

// After a put, sending the original definition again as a
// replace restores it: the stored fingerprint no longer
// matches it.
func TestReplaceAfterPutApplies(t *testing.T) {
	h := newHarness(t)
	h.ok(t, hourly(1, `{"v":1}`))
	h.ok(t, charge(2, map[string]string{"action": "put"}, `{"v":2}`))

	again := hourly(3, `{"v":1}`)
	again.Header["ce-recurrenceaction"] = []string{"replace"}
	h.ok(t, again)
	if sch := h.schedule(t, chargeKey); string(sch.Data) != `{"v":1}` || Revision(sch) != 3 {
		t.Fatalf("data %s revision %d, want the definition's data in revision 3", sch.Data, Revision(sch))
	}
}

// Occurrences published after a change carry the new data and
// revision, with the definition's headers.
func TestOccurrencesCarryNewData(t *testing.T) {
	h := newHarness(t)
	m := charge(1, map[string]string{"type": "interval", "rule": "PT0.2S"}, `{"v":1}`)
	m.Header["X-Tenant"] = []string{"acme"}
	h.ok(t, m)
	h.pub.waitFor(t, 1, 2*time.Second)

	h.ok(t, charge(2, map[string]string{"action": "patch"}, `{"v":2}`))
	n := len(h.pub.published())
	msgs := h.pub.waitFor(t, n+2, 3*time.Second)
	last := msgs[len(msgs)-1]
	attrs := h.b.Attributes(last.Header)
	if string(last.Data) != `{"v":2}` || attrs["hydrarevision"] != "2" || last.Header.Get("X-Tenant") != "acme" {
		t.Fatalf("occurrence %s revision %s headers %v, want the new data in revision 2", last.Data, attrs["hydrarevision"], last.Header)
	}
}

func TestDataChangeInOneBatch(t *testing.T) {
	h := newHarness(t)
	h.ok(t,
		hourly(1, `{"v":1}`),
		charge(2, map[string]string{"action": "patch"}, `{"plan":"pro"}`),
		charge(3, map[string]string{"action": "rollback"}, ""),
	)

	sch := h.schedule(t, chargeKey)
	if string(sch.Data) != `{"v":1}` || Revision(sch) != 3 || sch.NextRunAt == nil {
		t.Fatalf("data %s revision %d next %v, want revision 1's data in revision 3, scheduled", sch.Data, Revision(sch), sch.NextRunAt)
	}
}
