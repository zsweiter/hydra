package parsers

import (
	"slices"
	"testing"
)

func TestSplitRRule(t *testing.T) {
	cases := []struct {
		expr          string
		dtstart, tzid string
		parts         []string
		utc, floating bool
	}{
		{expr: "FREQ=DAILY;BYHOUR=9", parts: []string{"FREQ=DAILY", "BYHOUR=9"}},
		{expr: "RRULE:FREQ=DAILY", parts: []string{"FREQ=DAILY"}},
		{expr: "DTSTART=20260101T090000Z;FREQ=DAILY", dtstart: "20260101T090000Z", parts: []string{"FREQ=DAILY"}, utc: true},
		{expr: "FREQ=DAILY;DTSTART=20260101T090000", dtstart: "20260101T090000", parts: []string{"FREQ=DAILY"}, floating: true},
		{expr: "DTSTART:20260101T090000\nRRULE:FREQ=DAILY", dtstart: "20260101T090000", parts: []string{"FREQ=DAILY"}, floating: true},
		{expr: "DTSTART;TZID=America/Santiago:20260101T090000\nRRULE:FREQ=DAILY",
			dtstart: "20260101T090000", tzid: "America/Santiago", parts: []string{"FREQ=DAILY"}},
		{expr: "dtstart;TZID=Europe/Madrid:20260101\r\nFREQ=WEEKLY", dtstart: "20260101", tzid: "Europe/Madrid", parts: []string{"FREQ=WEEKLY"}},
	}
	for _, c := range cases {
		e, err := SplitRRule(c.expr)
		if err != nil {
			t.Fatalf("%q: %v", c.expr, err)
		}

		if e.DTStart != c.dtstart || e.TZID != c.tzid || !slices.Equal(e.Parts, c.parts) || e.UTC() != c.utc || e.Floating() != c.floating {
			t.Errorf("%q: got %+v (utc %v, floating %v)", c.expr, e, e.UTC(), e.Floating())
		}

		if !HasDTStart(c.expr) != (c.dtstart == "") {
			t.Errorf("%q: HasDTStart = %v", c.expr, HasDTStart(c.expr))
		}
	}

	for _, bad := range []string{
		"FREQ=DAILY\nFREQ=WEEKLY",
		"DTSTART;VALUE=DATE:20260101\nFREQ=DAILY",
		"DTSTART:20260101T090000\nRRULE:FREQ=DAILY;DTSTART=20260101T090000",
		"a\nb\nc",
	} {
		if _, err := SplitRRule(bad); err == nil {
			t.Errorf("%q: split, want an error", bad)
		}
	}
}

// What String writes, rrule-go reads back the same.
func TestRRuleExprStringParses(t *testing.T) {
	for _, expr := range []string{
		"FREQ=DAILY;BYHOUR=9",
		"RRULE:FREQ=DAILY;DTSTART=20260101T090000Z",
		"DTSTART;TZID=America/Santiago:20260101T090000\nRRULE:FREQ=DAILY;COUNT=3",
	} {
		e, err := SplitRRule(expr)
		if err != nil {
			t.Fatal(err)
		}

		a, err := NewRRuleParser().Parse(expr)
		if err != nil {
			t.Fatal(err)
		}

		b, err := NewRRuleParser().Parse(e.String())
		if err != nil {
			t.Fatalf("%q: %v", e.String(), err)
		}

		at := a.(RRuleSchedule).rrule.GetDTStart()
		bt := b.(RRuleSchedule).rrule.GetDTStart()
		if HasDTStart(expr) && !at.Equal(bt) {
			t.Errorf("%q → %q: DTSTART %s, want %s", expr, e.String(), bt, at)
		}
	}
}
