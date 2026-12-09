package rule

import (
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/parsers"
)

// occurrences returns the next n occurrences of r after from.
func occurrences(t *testing.T, r domain.ScheduleRule, from time.Time, n int) []time.Time {
	t.Helper()
	c, err := Compile(r)
	if err != nil {
		t.Fatal(err)
	}
	var out []time.Time
	for range n {
		next, ok := c.Next(from)
		if !ok {
			break
		}
		out = append(out, next)
		from = next
	}
	return out
}

// dailyAt is a cron and an RRULE firing every day at hh:mm in
// zone.
func dailyAt(zone string, hh, mm int, anchor time.Time) map[string]domain.ScheduleRule {
	cron := domain.NewCronScheduleRule(time.Date(0, 1, 1, hh, mm, 0, 0, time.UTC).Format("4 15") + " * * *").WithTimezone(zone)
	rrule := domain.NewRRuleScheduleRule(
		"FREQ=DAILY;BYHOUR=" + itoa(hh) + ";BYMINUTE=" + itoa(mm) + ";BYSECOND=0").WithTimezone(zone).WithStartAt(anchor)
	return map[string]domain.ScheduleRule{"cron": cron, "rrule": rrule}
}

func itoa(n int) string { return time.Date(0, 1, 1, 0, n, 0, 0, time.UTC).Format("4") }

func utc(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}

	return v.UTC()
}

// Santiago 2026: winter time starts April 5 at 00:00 (-03, the
// clocks go back to 23:00 of April 4, -04); summer time starts
// September 6 at 00:00 (-04, the clocks jump to 01:00, -03).
func TestDaylightSavingSantiago(t *testing.T) {
	santiago, _ := time.LoadLocation("America/Santiago")
	anchor := time.Date(2026, 1, 1, 0, 0, 0, 0, santiago)

	cases := []struct {
		name     string
		hh, mm   int
		from     time.Time
		want     []string
		whyItMay string
	}{
		{
			name: "00:30 the day it does not exist fires with the offset before the gap",
			hh:   0, mm: 30, from: time.Date(2026, 9, 4, 12, 0, 0, 0, santiago),
			want: []string{"2026-09-05T04:30:00Z", "2026-09-06T04:30:00Z", "2026-09-07T03:30:00Z"},
		},
		{
			name: "23:30 the day it repeats fires once, its first instant",
			hh:   23, mm: 30, from: time.Date(2026, 4, 3, 12, 0, 0, 0, santiago),
			want: []string{"2026-04-04T02:30:00Z", "2026-04-05T02:30:00Z", "2026-04-06T03:30:00Z"},
		},
		{
			name: "23:30 the day the clocks go forward still fires",
			hh:   23, mm: 30, from: time.Date(2026, 9, 5, 12, 0, 0, 0, santiago),
			want: []string{"2026-09-06T03:30:00Z", "2026-09-07T02:30:00Z"},
		},
		{
			name: "08:00 keeps its local time across the change",
			hh:   8, mm: 0, from: time.Date(2026, 4, 3, 12, 0, 0, 0, santiago),
			want: []string{"2026-04-04T11:00:00Z", "2026-04-05T12:00:00Z", "2026-04-06T12:00:00Z"},
		},
	}
	for _, c := range cases {
		for kind, r := range dailyAt("America/Santiago", c.hh, c.mm, anchor) {
			got := occurrences(t, r, c.from, len(c.want))
			for i, w := range c.want {
				if i >= len(got) || !got[i].Equal(utc(t, w)) {
					t.Errorf("%s (%s): got %v, want %v", c.name, kind, got, c.want)
					break
				}
			}
		}
	}
}

// Computed in summer time, an occurrence in winter time keeps
// its local time: the offset is the one of its date.
func TestOccurrenceInAnotherSeasonKeepsLocalTime(t *testing.T) {
	santiago, _ := time.LoadLocation("America/Santiago")
	rules := map[string]domain.ScheduleRule{
		"cron":  domain.NewCronScheduleRule("0 8 5 * *").WithTimezone("America/Santiago"),
		"rrule": domain.NewRRuleScheduleRule("FREQ=MONTHLY;BYMONTHDAY=5;BYHOUR=8;BYMINUTE=0;BYSECOND=0").WithTimezone("America/Santiago").WithStartAt(time.Date(2026, 1, 1, 0, 0, 0, 0, santiago)),
	}

	for kind, r := range rules {
		got := occurrences(t, r, time.Date(2026, 3, 10, 12, 0, 0, 0, santiago), 3)
		// April 5 is already winter time (-04), like May and June.
		want := []string{"2026-04-05T12:00:00Z", "2026-05-05T12:00:00Z", "2026-06-05T12:00:00Z"}
		for i, w := range want {
			if i >= len(got) || !got[i].Equal(utc(t, w)) {
				t.Fatalf("%s: got %v, want %v (08:00 in Santiago)", kind, got, want)
			}
		}
	}
}

// New York changes at 02:00: 02:30 does not exist on March 8,
// 2026, and 01:30 repeats on November 1.
func TestDaylightSavingNewYork(t *testing.T) {
	ny, _ := time.LoadLocation("America/New_York")
	anchor := time.Date(2026, 1, 1, 0, 0, 0, 0, ny)
	for kind, r := range dailyAt("America/New_York", 2, 30, anchor) {
		got := occurrences(t, r, time.Date(2026, 3, 7, 12, 0, 0, 0, ny), 3)
		want := []string{"2026-03-08T07:30:00Z", "2026-03-09T06:30:00Z"} // 03:30 EDT, the gap read in EST
		if len(got) < 2 || !got[0].Equal(utc(t, want[0])) || !got[1].Equal(utc(t, want[1])) {
			t.Errorf("02:30 (%s): got %v, want %v", kind, got, want)
		}
	}

	for kind, r := range dailyAt("America/New_York", 1, 30, anchor) {
		got := occurrences(t, r, time.Date(2026, 10, 31, 12, 0, 0, 0, ny), 2)
		want := []string{"2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z"} // the EDT one only
		if len(got) < 2 || !got[0].Equal(utc(t, want[0])) || !got[1].Equal(utc(t, want[1])) {
			t.Errorf("01:30 (%s): got %v, want %v", kind, got, want)
		}
	}
}

// A rule firing every minute fires each local time once: the
// hour that repeats passes once, then an hour of instants
// without a new local time.
func TestRepeatedHourEveryMinuteFiresOnce(t *testing.T) {
	santiago, _ := time.LoadLocation("America/Santiago")
	r := domain.NewCronScheduleRule("* * * * *").WithTimezone("America/Santiago")
	got := occurrences(t, r, time.Date(2026, 4, 4, 22, 58, 0, 0, santiago), 63)
	seen := map[string]bool{}
	for i, o := range got {
		local := o.In(santiago).Format("01-02 15:04")
		if seen[local] {
			t.Fatalf("local time %s fired twice", local)
		}
		seen[local] = true
		if i > 0 && o.Sub(got[i-1]) != time.Minute && !(local == "04-05 00:00" && o.Sub(got[i-1]) == time.Hour+time.Minute) {
			t.Fatalf("gap of %s at %s", o.Sub(got[i-1]), local)
		}
	}
}

// BenchmarkNextInZone measures Next of a daily rule in a zone
// with daylight saving: settled on local times (what Compile
// returns) against the parser alone, evaluated in the zone.
func BenchmarkNextInZone(b *testing.B) {
	santiago, _ := time.LoadLocation("America/Santiago")
	anchor := time.Date(2026, 1, 1, 0, 0, 0, 0, santiago)
	for kind, r := range dailyAt("America/Santiago", 8, 0, anchor) {
		settled, err := Compile(r)
		if err != nil {
			b.Fatal(err)
		}
		raw, err := parser.Parse(map[string]parsers.RecurrenceType{"cron": parsers.RecurrenceCron, "rrule": parsers.RecurrenceRrule}[kind], r.Expression)
		if err != nil {
			b.Fatal(err)
		}
		if kind == "cron" {
			raw = raw.(parsers.Zoned).InZone(santiago)
		} else {
			raw = raw.(parsers.RRuleSchedule).WithDTStart(anchor)
		}
		for name, c := range map[string]domain.CompiledSchedule{"settled": settled, "parser": compiledAdapter{inner: raw}} {
			b.Run(kind+"/"+name, func(b *testing.B) {
				i := 0
				for b.Loop() {
					// Over a year, both changes included.
					c.Next(anchor.Add(time.Duration(i%365) * 24 * time.Hour))
					i++
				}
			})
		}
	}
}
