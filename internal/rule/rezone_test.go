package rule

import (
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
)

func TestRezone(t *testing.T) {
	santiago, _ := time.LoadLocation("America/Santiago")
	daily8 := domain.NewCronScheduleRule("0 8 * * *").WithTimezone("America/Santiago")
	c, err := Compile(daily8)
	if err != nil {
		t.Fatal(err)
	}
	at := func(t time.Time) *time.Time { return &t }
	may5 := time.Date(2026, 5, 5, 8, 0, 0, 0, santiago) // 12:00Z

	// Stored with the zone data of its day: still an occurrence.
	if _, moved := Rezone(daily8, c, may5, at(may5.AddDate(0, 0, -1))); moved {
		t.Fatal("a current occurrence was moved")
	}

	// Stored an hour off, as an old tzdata that kept summer time
	// in May would have (08:00 -03 = 11:00Z): back to 08:00 -04.
	stale := may5.Add(-time.Hour)
	got, moved := Rezone(daily8, c, stale, at(may5.AddDate(0, 0, -1)))
	if !moved || !got.Equal(may5) {
		t.Fatalf("stale %s: got %s moved %v, want %s", stale.UTC(), got.UTC(), moved, may5.UTC())
	}

	// The other way: never before the last run.
	stale = may5.Add(time.Hour)
	got, moved = Rezone(daily8, c, stale, at(may5.Add(-time.Minute)))
	if !moved || !got.Equal(may5) {
		t.Fatalf("stale %s: got %s moved %v, want %s", stale.UTC(), got.UTC(), moved, may5.UTC())
	}
	got, _ = Rezone(daily8, c, stale, at(may5))
	if want := may5.AddDate(0, 0, 1); !got.Equal(want) {
		t.Fatalf("after its run: got %s, want %s", got.UTC(), want.UTC())
	}

	// Milliseconds, as stores keep them, are not a change.
	if _, moved := Rezone(daily8, c, may5.Add(400*time.Microsecond).Truncate(time.Millisecond), nil); moved {
		t.Fatal("millisecond precision read as a change")
	}

	// Instants and UTC rules are never moved.
	for _, r := range []domain.ScheduleRule{
		domain.NewIntervalScheduleRule(time.Hour).WithTimezone("America/Santiago"),
		domain.NewCronScheduleRule("0 8 * * *"),
		domain.NewCronScheduleRule("0 8 * * *").WithTimezone("UTC"),
	} {
		rc, err := Compile(r)
		if err != nil {
			t.Fatal(err)
		}
		if _, moved := Rezone(r, rc, stale.Add(17*time.Second), nil); moved {
			t.Errorf("%s %q in %q was moved", r.Type, r.Expression, r.Timezone)
		}
	}
}

func BenchmarkRezoneCurrent(b *testing.B) {
	santiago, _ := time.LoadLocation("America/Santiago")
	for kind, r := range dailyAt("America/Santiago", 8, 0, time.Date(2026, 1, 1, 0, 0, 0, 0, santiago)) {
		c, err := Compile(r)
		if err != nil {
			b.Fatal(err)
		}
		next, _ := c.Next(time.Date(2026, 5, 1, 0, 0, 0, 0, santiago))
		b.Run(kind, func(b *testing.B) {
			for b.Loop() {
				Rezone(r, c, next, nil)
			}
		})
	}
}
