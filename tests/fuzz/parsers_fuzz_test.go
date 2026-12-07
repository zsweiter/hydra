package fuzz

import (
	"testing"
	"time"

	"github.com/zsweiter/hydra/internal/parsers"
)

// scheduleParser is shared: it caches nothing per pattern, so
// fuzz inputs cannot warm a cache to hide slowness.
var scheduleParser = parsers.NewScheduleParser()

// nextWithin runs sch.Next(base) with a watchdog. A rule whose
// Next does not return within the budget is a DoS: the
// scheduler would hold its window hostage.
func nextWithin(t *testing.T, s parsers.Schedule, base time.Time, budget time.Duration) time.Time {
	t.Helper()
	done := make(chan time.Time, 1)
	go func() { defer close(done); done <- s.Next(base) }()
	select {
	case n := <-done:
		return n
	case <-time.After(budget):
		t.Fatalf("Next did not return within %v", budget)
		return time.Time{}
	}
}

// FuzzCronParse attacks the cron parser. Any accepted pattern
// must be usable: Next must terminate quickly and never move
// backwards.
func FuzzCronParse(f *testing.F) {
	for _, s := range []string{
		"*/5 * * * *", "0 0 * * MON-FRI", "@every 10s", "@daily",
		"TZ=UTC 0 0 * * *", "TZ=America/New_York 30 4 1,15 * *",
		"0 0 0 31 2 *",                       // Feb 31: never matches
		"0 0 0 999999999 *",                  // huge DOM
		"0-59/0 * * * *",                     // step 0
		"59-0 * * * *",                       // inverted range
		"* * * *", "* * * * * * * * * * * *", // wrong arity
		"0 0 * * MON..FRI", "@yearly 0 0 * * *", "0 24 * * *", "60 * * * *",
		"0 0 * * * \x00", "\xff\xfe\xfd", "*/0 * * * *",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, pattern string) {
		s, err := scheduleParser.Parse(parsers.RecurrenceCron, pattern)
		if err != nil {
			return
		}
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		n := nextWithin(t, s, base, 2*time.Second)
		// Zero time means "never fires again" (e.g. Feb 30); any
		// other answer must not move backwards.
		if !n.IsZero() && n.Before(base) {
			t.Fatalf("cron %q: Next(%v) = %v moved backwards", pattern, base, n)
		}
	})
}

// FuzzRRuleParse attacks the RRULE parser, the widest attack
// surface in the recurrence logic: RFC 5545 rules can be built
// to iterate for millennia (SECONDLY with UNTIL=9999...), and
// rrule-go walks every occurrence from DTSTART on each call.
// Hydra's parser must bound that work up front.
func FuzzRRuleParse(f *testing.F) {
	for _, s := range []string{
		"FREQ=SECONDLY;COUNT=2", "FREQ=DAILY;COUNT=3", "FREQ=WEEKLY;BYDAY=MO,WE,FR",
		// Unbounded iteration bombs.
		"FREQ=SECONDLY;UNTIL=99991231T235959Z",
		"FREQ=MINUTELY;BYSECOND=0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59;UNTIL=99991231T235959Z",
		"FREQ=SECONDLY;COUNT=999999999999",
		// No occurrence can ever exist: rrule-go would walk to year 9999.
		"FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=30",
		"FREQ=MONTHLY;BYMONTHDAY=31;BYMONTH=2,4,6,9,11",
		"FREQ=WEEKLY;BYDAY=SA,SU;WKST=MO;UNTIL=20200101T000000Z",
		"FREQ=YEARLY;BYWEEKNO=53", "FREQ=YEARLY;BYYEARDAY=366",
		"FREQ=SECONDLY;BYSETPOS=999999", "FREQ=YEARLY;BYSETPOS=-999999",
		"FREQ=HOURLY;INTERVAL=0", "FREQ=MONTHLY;INTERVAL=-1",
		"FREQ=SECONDLY;BYMONTHDAY=32", "FREQ=DAILY;BYHOUR=24",
		"FREQ=MONTHLY;BYDAY=5MO", "FREQ=MONTHLY;BYDAY=-5MO",
		"FREQ=YEARLY;BYYEARDAY=0", "FREQ=DAILY;BYMONTHDAY=0",
		"DTSTART=20260101T000000Z;FREQ=DAILY",
		"FREQ=DAILY;COUNT=2;UNTIL=20260101T000000Z", // COUNT and UNTIL together
		"FREQ=;", "FREQ=", "FREQ=BOGUS", "", "FREQ=SECONDLY;UNTIL=garbage",
		"FREQ=SECONDLY;COUNT=-1", "FREQ=SECONDLY;INTERVAL=99999999999999999999",
		"FREQ=YEARLY;BYWEEKNO=0", "FREQ=MONTHLY;BYMONTH=13",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, pattern string) {
		s, err := scheduleParser.Parse(parsers.RecurrenceRrule, pattern)
		if err != nil {
			return
		}
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		n := nextWithin(t, s, base, 2*time.Second)
		if !n.IsZero() && n.Before(base) {
			t.Fatalf("rrule %q: Next(%v) = %v moved backwards", pattern, base, n)
		}
	})
}

// FuzzRRuleNextRepeated asks the same rule for the next
// occurrence twice from the same instant: cached state must not
// make the second answer differ or hang.
func FuzzRRuleNextRepeated(f *testing.F) {
	f.Add("FREQ=SECONDLY;COUNT=5")
	f.Add("FREQ=DAILY;COUNT=3")
	f.Add("FREQ=MONTHLY;BYMONTHDAY=31;BYMONTH=2,4,6,9,11")
	f.Fuzz(func(t *testing.T, pattern string) {
		s, err := scheduleParser.Parse(parsers.RecurrenceRrule, pattern)
		if err != nil {
			return
		}
		base := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
		n1 := nextWithin(t, s, base, 2*time.Second)
		n2 := nextWithin(t, s, base, 2*time.Second)
		if !n1.Equal(n2) {
			t.Fatalf("rrule %q: Next is stateful: %v then %v", pattern, n1, n2)
		}
	})
}
