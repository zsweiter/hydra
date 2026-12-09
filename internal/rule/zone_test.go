package rule

import (
	"errors"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
)

func TestNormalizeZone(t *testing.T) {
	rrule := func(expr, tz string) domain.ScheduleRule {
		return domain.NewRRuleScheduleRule(expr).WithTimezone(tz)
	}
	cron := func(expr, tz string) domain.ScheduleRule {
		return domain.NewCronScheduleRule(expr).WithTimezone(tz)
	}
	const santiago, madrid = "America/Santiago", "Europe/Madrid"

	cases := []struct {
		name     string
		in       domain.ScheduleRule
		wantExpr string // "" keeps the expression
		wantTZ   string
		conflict bool
	}{
		{name: "rrule without zones", in: rrule("FREQ=DAILY", ""), wantTZ: ""},
		{name: "rrule zone only in Timezone", in: rrule("FREQ=DAILY", santiago), wantTZ: santiago},
		{name: "floating, no Timezone", in: rrule("DTSTART=20260105T090000;FREQ=DAILY", ""), wantTZ: ""},
		{name: "floating read in Timezone", in: rrule("DTSTART=20260105T090000;FREQ=DAILY", santiago),
			wantExpr: "DTSTART;TZID=America/Santiago:20260105T090000\nFREQ=DAILY", wantTZ: santiago},
		{name: "floating line read in Timezone", in: rrule("DTSTART:20260105T090000\nRRULE:FREQ=DAILY", santiago),
			wantExpr: "DTSTART;TZID=America/Santiago:20260105T090000\nRRULE:FREQ=DAILY", wantTZ: santiago},
		{name: "floating with UTC Timezone", in: rrule("DTSTART=20260105T090000;FREQ=DAILY", "UTC"), wantTZ: "UTC"},
		{name: "TZID adopted", in: rrule("DTSTART;TZID=Europe/Madrid:20260105T090000\nFREQ=DAILY", ""), wantTZ: madrid},
		{name: "TZID agrees", in: rrule("DTSTART;TZID=Europe/Madrid:20260105T090000\nFREQ=DAILY", madrid), wantTZ: madrid},
		{name: "TZID conflicts", in: rrule("DTSTART;TZID=Europe/Madrid:20260105T090000\nFREQ=DAILY", santiago), conflict: true},
		{name: "Z, no Timezone", in: rrule("DTSTART=20260105T090000Z;FREQ=DAILY", ""), wantTZ: ""},
		{name: "Z agrees with an alias of UTC", in: rrule("DTSTART=20260105T090000Z;FREQ=DAILY", "Etc/UTC"), wantTZ: "Etc/UTC"},
		{name: "Z conflicts", in: rrule("DTSTART=20260105T090000Z;FREQ=DAILY", santiago), conflict: true},
		{name: "floating UNTIL in UTC", in: rrule("FREQ=DAILY;UNTIL=20260110T090000", madrid),
			wantExpr: "FREQ=DAILY;UNTIL=20260110T080000Z", wantTZ: madrid},
		{name: "UNTIL from the TZID", in: rrule("DTSTART;TZID=Europe/Madrid:20260105T090000\nFREQ=DAILY;UNTIL=20260110T090000", ""),
			wantExpr: "DTSTART;TZID=Europe/Madrid:20260105T090000\nFREQ=DAILY;UNTIL=20260110T080000Z", wantTZ: madrid},
		{name: "UTC UNTIL kept", in: rrule("FREQ=DAILY;UNTIL=20260110T090000Z", madrid), wantTZ: madrid},
		{name: "cron without zones", in: cron("0 9 * * *", ""), wantTZ: ""},
		{name: "CRON_TZ adopted", in: cron("CRON_TZ=Europe/Madrid 0 9 * * *", ""), wantTZ: madrid},
		{name: "TZ agrees", in: cron("TZ=Europe/Madrid 0 9 * * *", madrid), wantTZ: madrid},
		{name: "CRON_TZ conflicts", in: cron("CRON_TZ=Europe/Madrid 0 9 * * *", santiago), conflict: true},
		{name: "interval untouched", in: domain.NewIntervalScheduleRule(time.Hour).WithTimezone(santiago), wantTZ: santiago},
	}
	for _, c := range cases {
		got, err := NormalizeZone(c.in)
		if c.conflict {
			if !errors.Is(err, ErrZoneConflict) {
				t.Errorf("%s: %v, want ErrZoneConflict", c.name, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		wantExpr := c.wantExpr
		if wantExpr == "" {
			wantExpr = c.in.Expression
		}
		if got.Expression != wantExpr || got.Timezone != c.wantTZ {
			t.Errorf("%s: %q in %q, want %q in %q", c.name, got.Expression, got.Timezone, wantExpr, c.wantTZ)
		}
	}

	for _, bad := range []domain.ScheduleRule{
		rrule("FREQ=DAILY", "Mars/Base"),
		rrule("DTSTART;TZID=Mars/Base:20260105T090000\nFREQ=DAILY", ""),
		cron("CRON_TZ=Mars/Base 0 9 * * *", ""),
	} {
		if _, err := NormalizeZone(bad); err == nil || errors.Is(err, ErrZoneConflict) {
			t.Errorf("%q in %q: %v, want an invalid zone", bad.Expression, bad.Timezone, err)
		}
	}
}

// A floating DTSTART fires at its wall-clock time in the
// rule's Timezone once normalized, not in UTC.
func TestNormalizeZoneFloatingFiresInTimezone(t *testing.T) {
	r := domain.NewRRuleScheduleRule("DTSTART=20260105T090000;FREQ=DAILY;COUNT=3").WithTimezone("America/Santiago")
	n, err := NormalizeZone(r)
	if err != nil {
		t.Fatal(err)
	}
	loc, _ := time.LoadLocation("America/Santiago")
	got, ok, err := FirstAfter(n, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil || !ok {
		t.Fatalf("first: %v %v", ok, err)
	}
	if want := time.Date(2026, 1, 5, 9, 0, 0, 0, loc); !got.Equal(want) {
		t.Fatalf("first occurrence %s, want %s", got, want)
	}
}

func TestNormalizeZoneRejectsLocal(t *testing.T) {
	for _, r := range []domain.ScheduleRule{
		domain.NewCronScheduleRule("0 9 * * *").WithTimezone("Local"),
		domain.NewCronScheduleRule("CRON_TZ=Local 0 9 * * *"),
		domain.NewRRuleScheduleRule("DTSTART;TZID=Local:20260105T090000\nFREQ=DAILY"),
	} {
		if _, err := NormalizeZone(r); !errors.Is(err, errLocalZone) {
			t.Errorf("%q in %q: %v, want Local refused", r.Expression, r.Timezone, err)
		}
	}
}

func TestNormalizeZoneStartConflict(t *testing.T) {
	loc, _ := time.LoadLocation("America/Santiago")
	at := func(t time.Time) *time.Time { return &t }
	cases := []struct {
		name     string
		expr, tz string
		start    *time.Time
		conflict bool
	}{
		{name: "no start", expr: "DTSTART=20260105T090000Z;FREQ=DAILY"},
		{name: "start without DTSTART", expr: "FREQ=DAILY", start: at(time.Now())},
		{name: "same UTC", expr: "DTSTART=20260105T090000Z;FREQ=DAILY", start: at(time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC))},
		{name: "same, sub-second start", expr: "DTSTART=20260105T090000Z;FREQ=DAILY", start: at(time.Date(2026, 1, 5, 9, 0, 0, 500, time.UTC))},
		{name: "same in TZID", expr: "DTSTART;TZID=America/Santiago:20260105T090000\nFREQ=DAILY", start: at(time.Date(2026, 1, 5, 9, 0, 0, 0, loc))},
		{name: "same floating in Timezone", expr: "DTSTART=20260105T090000;FREQ=DAILY", tz: "America/Santiago", start: at(time.Date(2026, 1, 5, 12, 0, 0, 0, time.UTC))},
		{name: "differs", expr: "DTSTART=20260105T090000Z;FREQ=DAILY", start: at(time.Date(2026, 1, 6, 9, 0, 0, 0, time.UTC)), conflict: true},
		{name: "differs by the zone", expr: "DTSTART;TZID=America/Santiago:20260105T090000\nFREQ=DAILY", start: at(time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)), conflict: true},
	}
	for _, c := range cases {
		r := domain.NewRRuleScheduleRule(c.expr).WithTimezone(c.tz)
		r.StartAt = c.start
		_, err := NormalizeZone(r)
		if c.conflict != errors.Is(err, ErrStartConflict) || (!c.conflict && err != nil) {
			t.Errorf("%s: %v, conflict %v", c.name, err, c.conflict)
		}
	}
}
