package bridge

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

func define(subject, id, group string, version int64) Message {
	rec := map[string]string{"id": id, "type": "interval", "rule": "PT1H"}
	if group != "" {
		rec["group"] = group
	}
	return msg(subject, version, rec, "body-"+id)
}

func groupChange(subject, group, action string, version int64) Message {
	return msg(subject, version, map[string]string{"group": group, "action": action}, "")
}

func oneChange(subject, id, action string, version int64) Message {
	return msg(subject, version, map[string]string{"id": id, "action": action}, "")
}

func (h *harness) status(t *testing.T, subject, id string) domain.ScheduleStatus {
	t.Helper()
	return h.schedule(t, ScheduleKey(subject, id)).Status
}

func (h *harness) members(t *testing.T, subject, group string) []string {
	t.Helper()
	ids, err := h.store.GroupMembers(context.Background(), storage.MemberQuery{Group: GroupKey(subject, group)})
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

// A group changes as a whole: its members, and nothing else.
// Groups are per subject; a resume of the group leaves alone
// the members paused one by one.
func TestGroupLifecycle(t *testing.T) {
	h := newHarness(t)
	const sub = "reminders"
	h.ok(t,
		define(sub, "a1", "tenant-7", 1),
		define(sub, "a2", "tenant-7", 2),
		define(sub, "a3", "tenant-7", 3),
		define(sub, "solo", "", 4),
		define("other", "x1", "tenant-7", 5), // same name, another subject
	)
	if got := h.members(t, sub, "tenant-7"); fmt.Sprint(got) != "[reminders|a1 reminders|a2 reminders|a3]" {
		t.Fatalf("members = %v", got)
	}

	h.ok(t, oneChange(sub, "a3", "pause", 6), groupChange(sub, "tenant-7", "pause", 7))
	for id, want := range map[string]domain.ScheduleStatus{"a1": domain.SchedulePaused, "a2": domain.SchedulePaused, "a3": domain.SchedulePaused, "solo": domain.ScheduleActive} {
		if got := h.status(t, sub, id); got != want {
			t.Fatalf("%s = %v, want %v", id, got, want)
		}
	}
	if got := h.status(t, "other", "x1"); got != domain.ScheduleActive {
		t.Fatalf("a group of another subject changed: %v", got)
	}
	a1 := h.schedule(t, ScheduleKey(sub, "a1"))
	if a1.Version != 7 || Lifecycle(a1)["state_by"] != "group" || Lifecycle(a1)["state_trace_id"] != "evt-7" {
		t.Fatalf("a1 = version %d, lifecycle %v", a1.Version, Lifecycle(a1))
	}

	h.ok(t, groupChange(sub, "tenant-7", "resume", 8))
	if h.status(t, sub, "a1") != domain.ScheduleActive || h.status(t, sub, "a2") != domain.ScheduleActive {
		t.Fatal("resume of the group did not resume its members")
	}
	if got := h.status(t, sub, "a3"); got != domain.SchedulePaused {
		t.Fatalf("a3 = %v: resume of the group resumed a member paused on its own", got)
	}

	h.ok(t, groupChange(sub, "tenant-7", "cancel", 9))
	for _, id := range []string{"a1", "a2", "a3"} {
		if got := h.status(t, sub, id); got != domain.ScheduleCancelled {
			t.Fatalf("%s = %v, want cancelled", id, got)
		}
	}
	// Cancelled members stay in the group, as history.
	counts, _ := h.store.GroupScheduleCounts(context.Background(), GroupKey(sub, "tenant-7"))
	if !maps.Equal(counts, map[domain.ScheduleStatus]int64{domain.ScheduleCancelled: 3}) {
		t.Fatalf("counts = %v", counts)
	}

	h.ok(t, groupChange(sub, "tenant-7", "delete", 10))
	if got := h.members(t, sub, "tenant-7"); len(got) != 0 {
		t.Fatalf("members after delete = %v", got)
	}
	if got := h.status(t, sub, "solo"); got != domain.ScheduleActive {
		t.Fatalf("solo = %v", got)
	}
	m := h.b.Metrics()
	if m.GroupChanges.Load() != 4 || m.GroupMembersChanged.Load() != 2+2+3+3 {
		t.Fatalf("metrics: %d changes, %d members", m.GroupChanges.Load(), m.GroupMembersChanged.Load())
	}
}

// The order of the stream holds between a group's change and
// its members': an older change of a member processed later is
// stale, a newer one processed earlier wins, and a redelivered
// change of the group changes nothing more.
func TestGroupOrdering(t *testing.T) {
	h := newHarness(t)
	const sub = "reminders"
	h.ok(t, define(sub, "a1", "g", 1), define(sub, "a2", "g", 2))

	// a2 resumed at 6 (after the pause at 5), processed first.
	h.ok(t, oneChange(sub, "a2", "pause", 4))
	h.ok(t, oneChange(sub, "a2", "resume", 6))
	h.ok(t, groupChange(sub, "g", "cancel", 5))
	if got := h.status(t, sub, "a1"); got != domain.ScheduleCancelled {
		t.Fatalf("a1 = %v, want cancelled", got)
	}
	if got := h.status(t, sub, "a2"); got != domain.ScheduleActive {
		t.Fatalf("a2 = %v: the older change of the group won", got)
	}

	// A pause of a1 older than the cancel arrives late.
	h.ok(t, oneChange(sub, "a1", "resume", 3))
	if got := h.status(t, sub, "a1"); got != domain.ScheduleCancelled {
		t.Fatalf("a1 = %v after a stale change", got)
	}

	before := h.b.Metrics().GroupMembersChanged.Load()
	h.ok(t, groupChange(sub, "g", "cancel", 5)) // redelivered
	if after := h.b.Metrics().GroupMembersChanged.Load(); after != before {
		t.Fatalf("a redelivery changed %d members", after-before)
	}
}

// In one batch, a change of a group sees the changes before it
// and not those after it.
func TestGroupInBatch(t *testing.T) {
	h := newHarness(t)
	const sub = "reminders"
	results := h.handle(t,
		define(sub, "a1", "g", 1),
		groupChange(sub, "g", "pause", 2),
		define(sub, "a2", "g", 3),
	)
	for i, r := range results {
		if r.Outcome != Ack {
			t.Fatalf("message %d: %v %v", i, r.Outcome, r.Err)
		}
	}
	if got := h.status(t, sub, "a1"); got != domain.SchedulePaused {
		t.Fatalf("a1 = %v, want paused", got)
	}
	if got := h.status(t, sub, "a2"); got != domain.ScheduleActive {
		t.Fatalf("a2 = %v: created after the pause, want active", got)
	}
}

// A group spanning several pages changes whole.
func TestGroupManyMembers(t *testing.T) {
	h := newHarness(t)
	const sub, n = "reminders", groupPage*2 + 3
	var msgs []Message
	for i := range n {
		msgs = append(msgs, define(sub, fmt.Sprintf("s%04d", i), "big", int64(i+1)))
	}
	h.ok(t, msgs...)
	h.ok(t, groupChange(sub, "big", "pause", n+1))
	counts, _ := h.store.GroupScheduleCounts(context.Background(), GroupKey(sub, "big"))
	if counts[domain.SchedulePaused] != n {
		t.Fatalf("counts = %v, want %d paused", counts, n)
	}
}

// Moving a schedule to another group is a replace: a new
// revision in the new group; a create cannot.
func TestGroupMembershipChanges(t *testing.T) {
	h := newHarness(t)
	const sub = "reminders"
	h.ok(t, define(sub, "a1", "g1", 1))

	if r := h.handle(t, define(sub, "a1", "g2", 2)); r[0].Outcome != Discard {
		t.Fatalf("create into another group: %v, want a conflict", r[0].Outcome)
	}
	replace := define(sub, "a1", "g2", 3)
	replace.Header["ce-recurrenceaction"] = []string{"replace"}
	h.ok(t, replace)

	if got := h.members(t, sub, "g2"); fmt.Sprint(got) != "[reminders|a1]" {
		t.Fatalf("members of g2 = %v", got)
	}
	// The archived revision is history, not a member of the group
	// it had, which it still names.
	if got := h.members(t, sub, "g1"); len(got) != 0 {
		t.Fatalf("members of g1 = %v, want none", got)
	}
	if got := GroupName(h.schedule(t, ScheduleKey(sub, "a1")+"#1")); got != "g1" {
		t.Fatalf("GroupName of the revision = %q, want g1", got)
	}
	if got := GroupName(h.schedule(t, ScheduleKey(sub, "a1"))); got != "g2" {
		t.Fatalf("GroupName = %q", got)
	}
}

// Occurrences carry the group, so consumers can tell them apart.
func TestGroupOnOccurrences(t *testing.T) {
	h := newHarness(t)
	m := msg("reminders", 1, map[string]string{"id": "a1", "type": "interval", "rule": "PT0.05S", "group": "tenant-7"}, "x")
	h.ok(t, m)
	h.ok(t, msg("reminders", 2, map[string]string{"id": "b1", "type": "interval", "rule": "PT0.05S"}, "x"))

	deadline := time.Now().Add(2 * time.Second)
	seen := map[string]string{}
	for time.Now().Before(deadline) && len(seen) < 2 {
		for _, o := range h.pub.published() {
			attrs := h.b.Attributes(o.Header)
			seen[attrs["hydraschedule"]] = attrs["hydragroup"]
		}
		time.Sleep(10 * time.Millisecond)
	}
	if seen["a1"] != "tenant-7" {
		t.Fatalf("occurrence of a1: hydragroup %q, want tenant-7", seen["a1"])
	}
	if g, ok := seen["b1"]; !ok || g != "" {
		t.Fatalf("occurrence of b1: hydragroup %q (seen %v), want none", g, ok)
	}
}

// Only state changes apply to a whole group.
func TestGroupRejects(t *testing.T) {
	h := newHarness(t)
	for name, m := range map[string]Message{
		"create without id":    msg("reminders", 1, map[string]string{"group": "g", "type": "once"}, ""),
		"put to a group":       msg("reminders", 2, map[string]string{"group": "g", "action": "put"}, "x"),
		"pause one with group": msg("reminders", 3, map[string]string{"id": "a", "group": "g", "action": "pause"}, ""),
		"bad group":            groupChange("reminders", "a b", "pause", 4),
	} {
		if r := h.handle(t, m); r[0].Outcome != Discard {
			t.Errorf("%s: outcome %v, want discard", name, r[0].Outcome)
		}
	}
}
