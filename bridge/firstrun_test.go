package bridge

import (
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
)

// An RRULE without recurrencestart is anchored to its message,
// and an occurrence on the anchor counts for COUNT: it must
// fire even though the message is processed a moment later.
func TestRRuleFiresOccurrenceOnItsAnchor(t *testing.T) {
	h := newHarness(t)
	// catch_up: a busy machine firing late must not turn the
	// first occurrence, up to a second and a bit in the past
	// once the anchor is cut to the second, into a misfire.
	m := msg("payments.charge", 1, map[string]string{"id": "sub-1", "type": "rrule", "rule": "FREQ=SECONDLY;INTERVAL=1;COUNT=3", "misfire": "catch_up"}, "")
	m.Time = time.Now().Add(-300 * time.Millisecond)
	h.ok(t, m)

	h.pub.waitFor(t, 3, 5*time.Second)
	time.Sleep(1500 * time.Millisecond) // a 4th would be due by now
	if got := len(h.pub.published()); got != 3 {
		t.Fatalf("published %d occurrences, want COUNT=3", got)
	}
	if sch := h.schedule(t, "payments.charge|sub-1"); sch.Status != domain.ScheduleFinished {
		t.Fatalf("status %s, want finished", sch.Status)
	}
}

// The first occurrence is the anchor itself, not one period
// later: either it is still pending, or it has already fired
// and the next is an hour after it.
func TestRRuleFirstRunIsTheAnchor(t *testing.T) {
	h := newHarness(t)
	anchor := time.Now().Add(-2 * time.Second).Truncate(time.Second)
	m := msg("payments.charge", 1, map[string]string{"id": "sub-2", "type": "rrule", "rule": "FREQ=HOURLY;COUNT=12"}, "")
	m.Time = anchor
	h.ok(t, m)

	sch := h.schedule(t, "payments.charge|sub-2")
	pending := sch.GeneratedJobs == 0 && sch.NextRunAt != nil && sch.NextRunAt.Equal(anchor)
	fired := sch.GeneratedJobs == 1 && sch.NextRunAt != nil && sch.NextRunAt.Equal(anchor.Add(time.Hour))
	if !pending && !fired {
		t.Fatalf("next run %v (generated %d), want the anchor %v", sch.NextRunAt, sch.GeneratedJobs, anchor)
	}
}

// An explicit recurrencestart in the past keeps its meaning:
// occurrences before now are not replayed.
func TestRRuleExplicitPastStartSkipsPast(t *testing.T) {
	h := newHarness(t)
	start := time.Now().Add(-time.Hour).Truncate(time.Second)
	m := msg("payments.charge", 1, map[string]string{"id": "sub-3", "type": "rrule", "rule": "FREQ=MINUTELY;COUNT=600", "start": start.Format(time.RFC3339)}, "")
	h.ok(t, m)

	sch := h.schedule(t, "payments.charge|sub-3")
	if sch.NextRunAt == nil || !sch.NextRunAt.After(time.Now().Add(-time.Second)) {
		t.Fatalf("next run %v, want after now", sch.NextRunAt)
	}
}
