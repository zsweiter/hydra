package hydra

import (
	"errors"
	"testing"
)

func TestUpsertScheduleZone(t *testing.T) {
	q, ctx := startQueue(t)
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopQueue(t, ctx, q) })

	conflict := NewJobSchedule("c", "report", nil,
		RRuleRule("DTSTART;TZID=Europe/Madrid:20260105T090000\nFREQ=DAILY").WithTimezone("America/Santiago"))
	if err := q.UpsertSchedule(ctx, "reports", conflict); !errors.Is(err, ErrZoneConflict) {
		t.Fatalf("upsert: %v, want ErrZoneConflict", err)
	}

	adopted := NewJobSchedule("a", "report", nil, CronRule("CRON_TZ=Europe/Madrid 0 9 * * *"))
	if err := q.UpsertSchedule(ctx, "reports", adopted); err != nil {
		t.Fatal(err)
	}
	sch, err := q.GetSchedule(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if sch.Rule.Timezone != "Europe/Madrid" {
		t.Fatalf("stored timezone %q, want the CRON_TZ", sch.Rule.Timezone)
	}
}
