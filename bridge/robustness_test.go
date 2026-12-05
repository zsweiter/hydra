package bridge

import (
	"testing"
	"time"
)

// Definitions found by fuzzing that used to crash the process
// (a panic redelivered forever) or take a core for seconds per
// message. Each must now be answered quickly, without a panic.
func TestHostileDefinitions(t *testing.T) {
	h := newHarness(t)
	for i, tc := range []struct {
		name string
		rec  map[string]string
		want Outcome
	}{
		{"cron time zone without schedule", map[string]string{"id": "a", "type": "cron", "rule": "TZ=UTC"}, Discard},
		{"cron empty time zone", map[string]string{"id": "b", "type": "cron", "rule": "TZ= * * * * *"}, Discard},
		{"rrule second by second from a year ago", map[string]string{"id": "c", "type": "rrule", "rule": "FREQ=SECONDLY", "start": time.Now().AddDate(-1, 0, 0).UTC().Format(time.RFC3339)}, Ack},
		{"rrule interval never on its hours", map[string]string{"id": "d", "type": "rrule", "rule": "FREQ=HOURLY;INTERVAL=6;BYHOUR=8,20,9", "start": "2026-01-01T10:00:00Z"}, Discard},
		{"rrule setpos beyond its period", map[string]string{"id": "e", "type": "rrule", "rule": "FREQ=SECONDLY;BYHOUR=12,15;BYSETPOS=2"}, Discard},
		{"rrule February 30", map[string]string{"id": "f", "type": "rrule", "rule": "FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=30"}, Discard},
		{"rrule huge count", map[string]string{"id": "g", "type": "rrule", "rule": "FREQ=SECONDLY;COUNT=999999999"}, Discard},
		{"offset past the duration range", map[string]string{"id": "h", "type": "interval", "rule": "PT1M", "offset": "PT9223372036.854775808S"}, Discard},
		{"interval past the duration range", map[string]string{"id": "i", "type": "interval", "rule": "P999999999999D"}, Discard},
		{"invalid time zone", map[string]string{"id": "j", "type": "interval", "rule": "PT1M", "timezone": "Mars/Olympus"}, Discard},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			res := h.handle(t, msg("hostile.subject", int64(i+1), tc.rec, ""))
			if took := time.Since(start); took > 500*time.Millisecond {
				t.Errorf("took %v", took)
			}
			if res[0].Outcome != tc.want {
				t.Errorf("outcome %v (err %v), want %v", res[0].Outcome, res[0].Err, tc.want)
			}
		})
	}

	// The scheduler is still responsive afterwards.
	h.ok(t, msg("hostile.subject", 100, map[string]string{"id": "ok", "type": "interval", "rule": "PT0.05S", "count": "2"}, ""))
	h.pub.waitFor(t, 2, 3*time.Second)
}
