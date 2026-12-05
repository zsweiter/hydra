package parsers

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/teambition/rrule-go"
)

// randomRule builds a random RRULE and how far after DTSTART
// to query it, for a few thousand periods at most.
func randomRule(rng *rand.Rand) (string, time.Duration) {
	freqs := []struct {
		name string
		unit time.Duration
	}{
		{"YEARLY", 366 * 24 * time.Hour}, {"MONTHLY", 31 * 24 * time.Hour}, {"WEEKLY", 7 * 24 * time.Hour},
		{"DAILY", 24 * time.Hour}, {"HOURLY", time.Hour}, {"MINUTELY", time.Minute}, {"SECONDLY", time.Second},
	}
	f := freqs[rng.IntN(len(freqs))]
	parts := []string{"FREQ=" + f.name}
	interval := 1
	if rng.IntN(3) == 0 {
		interval = 1 + rng.IntN(7)
		parts = append(parts, fmt.Sprintf("INTERVAL=%d", interval))
	}
	pick := func(name string, lo, hi, n int) {
		var vals []string
		for range 1 + rng.IntN(n) {
			vals = append(vals, fmt.Sprint(lo+rng.IntN(hi-lo+1)))
		}
		parts = append(parts, name+"="+strings.Join(vals, ","))
	}
	if rng.IntN(4) == 0 {
		pick("BYMONTH", 1, 12, 3)
	}
	if rng.IntN(4) == 0 {
		if rng.IntN(2) == 0 {
			pick("BYMONTHDAY", 1, 31, 3)
		} else {
			parts = append(parts, fmt.Sprintf("BYMONTHDAY=-%d", 1+rng.IntN(5)))
		}
	}
	if rng.IntN(4) == 0 {
		days := []string{"MO", "TU", "WE", "TH", "FR", "SA", "SU"}
		var vals []string
		for range 1 + rng.IntN(3) {
			d := days[rng.IntN(7)]
			if (f.name == "MONTHLY" || f.name == "YEARLY") && rng.IntN(2) == 0 {
				d = fmt.Sprintf("%+d%s", []int{1, 2, -1}[rng.IntN(3)], d)
			}
			vals = append(vals, d)
		}
		parts = append(parts, "BYDAY="+strings.Join(vals, ","))
	}
	if rng.IntN(3) == 0 {
		pick("BYHOUR", 0, 23, 3)
	}
	if rng.IntN(3) == 0 {
		pick("BYMINUTE", 0, 59, 2)
	}
	if rng.IntN(5) == 0 {
		pick("BYSECOND", 0, 59, 2)
	}
	if rng.IntN(6) == 0 {
		parts = append(parts, fmt.Sprintf("BYSETPOS=%d", []int{1, 2, -1}[rng.IntN(3)]))
	}
	if rng.IntN(5) == 0 {
		parts = append(parts, fmt.Sprintf("COUNT=%d", 1+rng.IntN(3000)))
	}
	if rng.IntN(6) == 0 {
		parts = append(parts, "WKST="+[]string{"MO", "SU", "WE"}[rng.IntN(3)])
	}
	span := f.unit * time.Duration(interval) * time.Duration(50+rng.IntN(3000))
	return strings.Join(parts, ";"), span
}

// TestRRuleAnchorMatchesFullWalk checks that the re-anchored
// Next returns exactly what rrule-go returns iterating from
// DTSTART, for random rules, zones and query times.
func TestRRuleAnchorMatchesFullWalk(t *testing.T) {
	seed := uint64(time.Now().UnixNano())
	rng := rand.New(rand.NewPCG(seed, 7))
	zones := []string{"UTC", "America/Santiago", "Europe/Madrid", "Australia/Lord_Howe", "Asia/Kolkata", "America/New_York"}
	rules := 400
	if testing.Short() {
		rules = 40
	}

	checked := 0
	for range rules {
		pattern, span := randomRule(rng)
		loc, _ := LoadLocation(zones[rng.IntN(len(zones))])
		start := time.Date(2019+rng.IntN(4), time.Month(1+rng.IntN(12)), 1+rng.IntN(28), rng.IntN(24), rng.IntN(60), rng.IntN(60), 0, loc)

		ref, err := rrule.StrToRRule(pattern)
		if err != nil {
			continue
		}
		ref.DTStart(start)
		parsed, err := NewRRuleParser().Parse(pattern)
		if err != nil {
			continue // rejected: never matches
		}
		sched := parsed.(RRuleSchedule).WithDTStart(start)
		if sched.Validate() != nil {
			continue // never matches: rrule-go would walk to year 9999
		}

		// Increasing times, as the scheduler asks, then a few
		// earlier ones.
		var at []time.Time
		for i := range 8 {
			at = append(at, start.Add(span*time.Duration(i+1)/8+time.Duration(rng.Int64N(int64(time.Hour)))))
		}
		at = append(at, start.Add(span/3), start.Add(-time.Hour), start)
		for _, q := range at {
			var want time.Time
			done := make(chan struct{})
			go func() { want = ref.After(q, false); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("seed %d: %s DTSTART %s: rrule-go did not answer After(%s): a rule Validate should reject", seed, pattern, start, q)
			}
			if got := sched.Next(q); !got.Equal(want) {
				t.Fatalf("seed %d: %s DTSTART %s, Next(%s) = %s, want %s", seed, pattern, start, q, got, want)
			}
			checked++
		}
	}
	t.Logf("seed %d: %d queries checked", seed, checked)
}

// TestRRuleNextOldStartIsCheap is the regression for a rule
// whose DTSTART lies far in the past: one Next used to walk
// every occurrence since then (seconds of CPU per call).
func TestRRuleNextOldStartIsCheap(t *testing.T) {
	parsed, err := NewRRuleParser().Parse("FREQ=SECONDLY")
	if err != nil {
		t.Fatal(err)
	}
	sched := parsed.(RRuleSchedule).WithDTStart(time.Now().AddDate(-2, 0, 0))

	start := time.Now()
	now := time.Now()
	for i := range 1000 {
		if next := sched.Next(now.Add(time.Duration(i) * time.Second)); next.IsZero() {
			t.Fatal("no next occurrence")
		}
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("1000 Next calls took %v", took)
	}
}

func TestRRuleCountCap(t *testing.T) {
	if _, err := NewRRuleParser().Parse(fmt.Sprintf("FREQ=SECONDLY;COUNT=%d", MaxRRuleCount+1)); err == nil {
		t.Fatal("expected COUNT above the cap to be rejected")
	}
	if _, err := NewRRuleParser().Parse(fmt.Sprintf("FREQ=DAILY;COUNT=%d", MaxRRuleCount)); err != nil {
		t.Fatal(err)
	}
}

// TestRRuleConcurrentNext shares one compiled rule between
// goroutines, as the compile cache does (run with -race).
func TestRRuleConcurrentNext(t *testing.T) {
	parsed, err := NewRRuleParser().Parse("FREQ=MINUTELY;COUNT=5000")
	if err != nil {
		t.Fatal(err)
	}
	sched := parsed.(RRuleSchedule).WithDTStart(time.Now().Add(-24 * time.Hour))
	done := make(chan struct{})
	for g := range 8 {
		go func() {
			defer func() { done <- struct{}{} }()
			for i := range 200 {
				sched.Next(time.Now().Add(time.Duration(g*i) * time.Minute))
			}
		}()
	}
	for range 8 {
		<-done
	}
}
