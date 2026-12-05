package parsers

import (
	"testing"
	"time"
)

func TestRRuleRejectsRulesThatNeverMatch(t *testing.T) {
	start := time.Date(2020, 3, 5, 10, 0, 0, 0, time.UTC) // a Thursday, 10:00:00
	for _, tc := range []struct {
		rule string
		ok   bool
	}{
		{"FREQ=SECONDLY;BYHOUR=12,15;BYSETPOS=2", false},
		{"FREQ=HOURLY;INTERVAL=6;BYHOUR=8,20,9;BYMINUTE=19", false},
		{"FREQ=HOURLY;INTERVAL=6;BYHOUR=16", true},
		{"FREQ=SECONDLY;INTERVAL=3;BYSECOND=44", false},
		{"FREQ=SECONDLY;INTERVAL=3;BYSECOND=45", true},
		{"FREQ=DAILY;BYMINUTE=1;BYSETPOS=2", false},
		{"FREQ=DAILY;BYMINUTE=1,2;BYSETPOS=2", true},
		{"FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=30", false},
		{"FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29", true},
		{"FREQ=MONTHLY;BYMONTH=4,6;BYMONTHDAY=31", false},
		{"FREQ=MONTHLY;BYMONTHDAY=-31", true},
		{"FREQ=DAILY;INTERVAL=7;BYDAY=MO", false},
		{"FREQ=DAILY;INTERVAL=7;BYDAY=TH", true},
		{"FREQ=DAILY;INTERVAL=2;BYDAY=MO", true},
		{"FREQ=MONTHLY;INTERVAL=12;BYMONTH=4", false},
		{"FREQ=MONTHLY;INTERVAL=6;BYMONTH=9", true},
		{"FREQ=MINUTELY;INTERVAL=7;BYHOUR=3;BYMINUTE=0", true},
		{"FREQ=MINUTELY;INTERVAL=60;BYMINUTE=30", false},
		{"FREQ=WEEKLY;BYDAY=MO;BYSETPOS=2", false},
		{"FREQ=MONTHLY;BYDAY=MO;BYSETPOS=-1", true},
	} {
		p, err := NewRRuleParser().Parse(tc.rule)
		if err == nil {
			err = p.(RRuleSchedule).WithDTStart(start).Validate()
		}
		if (err == nil) != tc.ok {
			t.Errorf("%s: err %v, want ok=%v", tc.rule, err, tc.ok)
			continue
		}
		if err == nil {
			// A feasible rule finds its next occurrence quickly.
			sched := p.(RRuleSchedule).WithDTStart(start)
			done := make(chan time.Time, 1)
			go func() { done <- sched.Next(start.Add(time.Hour)) }()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatalf("%s: Next did not return", tc.rule)
			}
		}
	}
}
