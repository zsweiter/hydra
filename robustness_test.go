package hydra

import (
	"context"
	"testing"
	"time"
)

// The queue API rejects the rules the broker bridge rejects:
// rules that never match (rrule-go would search them until the
// year 9999) and unknown time zones, whatever the rule type.
func TestUpsertRejectsHostileRules(t *testing.T) {
	q := New(Config{MinWorkers: 1, MaxWorkers: 1, LeaseTTL: time.Minute})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	q.Handle("q", func(context.Context, *Job) error { return nil })
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	for name, rule := range map[string]ScheduleRule{
		"interval with unknown zone": IntervalRule(time.Minute).WithTimezone("Mars/Olympus"),
		"rrule never on its hours":   RRuleRule("FREQ=HOURLY;INTERVAL=6;BYHOUR=8,20,9").WithStartAt(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)),
		"rrule February 30":          RRuleRule("FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=30"),
		"cron zone without schedule": CronRule("TZ=UTC"),
	} {
		start := time.Now()
		err := q.UpsertSchedule(ctx, "q", NewJobSchedule("", name, nil, rule))
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
		if took := time.Since(start); took > time.Second {
			t.Errorf("%s: took %v", name, took)
		}
	}
}
