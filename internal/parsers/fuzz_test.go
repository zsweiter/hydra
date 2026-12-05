package parsers

import (
	"testing"
	"time"
)

func checkNext(t *testing.T, s Schedule, pattern string) {
	base := time.Date(2026, 3, 8, 1, 59, 59, 0, time.UTC)
	done := make(chan time.Time, 1)
	go func() {
		n := base
		for range 50 {
			nx := s.Next(n)
			if nx.IsZero() {
				break
			}
			if !nx.After(n) {
				panic("Next not strictly increasing for " + pattern + ": " + n.String() + " -> " + nx.String())
			}
			n = nx
		}
		done <- n
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("Next too slow / hung for %q", pattern)
	}
}

func FuzzCron(f *testing.F) {
	for _, s := range []string{"*/5 * * * *", "0 0 29 2 *", "0 0 31 4 *", "@every 1s", "@monthly", "TZ=America/Santiago 30 2 * * *", "CRON_TZ=Europe/Madrid 0 2 * * 0", "5-1/3 * * * *", "0 0 L * *", "* * * * MON-FRI"} {
		f.Add(s)
	}

	p := NewScheduleParser()
	f.Fuzz(func(t *testing.T, s string) {
		sch, err := p.Parse(RecurrenceCron, s)
		if err != nil || sch == nil {
			return
		}
		checkNext(t, sch, s)
	})
}

func FuzzRRule(f *testing.F) {
	for _, s := range []string{"FREQ=DAILY", "FREQ=MONTHLY;BYMONTHDAY=31", "FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=30", "DTSTART:20260101T000000Z\nRRULE:FREQ=SECONDLY;INTERVAL=1", "FREQ=WEEKLY;BYDAY=MO,WE;COUNT=5", "FREQ=MINUTELY;BYSETPOS=-1;BYHOUR=25"} {
		f.Add(s)
	}
	p := NewScheduleParser()
	f.Fuzz(func(t *testing.T, s string) {
		sch, err := p.Parse(RecurrenceRrule, s)
		if err != nil || sch == nil {
			return
		}
		if rs, ok := sch.(RRuleSchedule); ok && rs.Validate() != nil {
			return // rejected when compiled
		}
		checkNext(t, sch, s)
	})
}
