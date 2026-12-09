package bridge

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/pkg/logger"
)

// logBuffer records the bridge's logs as JSON lines.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// entries returns the records logged with message msg.
func (l *logBuffer) entries(t *testing.T, msg string) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(l.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if rec["msg"] == msg {
			out = append(out, rec)
		}
	}
	return out
}

func (h *harness) captureLogs() *logBuffer {
	l := &logBuffer{}
	h.b.log = logger.NewSlog(slog.New(slog.NewJSONHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug})))
	return l
}

func TestZoneConflictIsDiscardedAsError(t *testing.T) {
	h := newHarness(t)
	logs := h.captureLogs()

	m := msg("s", 1, map[string]string{
		"id": "x", "type": "rrule", "timezone": "America/Santiago",
		"rule": "DTSTART=20260105T090000Z;FREQ=DAILY",
	}, "")
	r := h.handle(t, m)[0]
	if r.Outcome != Discard || !errors.Is(r.Err, contract.ErrInvalid) {
		t.Fatalf("%v %v, want Discard with ErrInvalid", r.Outcome, r.Err)
	}

	got := logs.entries(t, r.Err.Error())
	if len(got) != 1 {
		t.Fatalf("logged %d errors for it, want 1", len(got))
	}
	rec := got[0]
	for k, want := range map[string]any{
		"level": "ERROR", "event": "definition_invalid", "attribute": contract.AttrTimezone,
		"recurrence_id": "x", "type": "rrule", "timezone": "America/Santiago",
		"rule": "DTSTART=20260105T090000Z;FREQ=DAILY",
	} {
		if rec[k] != want {
			t.Errorf("%s = %v, want %v", k, rec[k], want)
		}
	}
}

func TestRuleParseFailureLogsErrorWithAttribute(t *testing.T) {
	h := newHarness(t)
	logs := h.captureLogs()

	r := h.handle(t, msg("s", 1, map[string]string{"id": "x", "type": "cron", "rule": "not a cron"}, ""))[0]
	if r.Outcome != Discard {
		t.Fatalf("%v %v, want Discard", r.Outcome, r.Err)
	}
	got := logs.entries(t, r.Err.Error())
	if len(got) != 1 || got[0]["level"] != "ERROR" || got[0]["attribute"] != contract.AttrRule {
		t.Fatalf("logged %v, want one ERROR naming %s", got, contract.AttrRule)
	}
}

// A change to a schedule that ended breaks the contract too
// (ErrScheduleEnded wraps contract.ErrInvalid): an error.
func TestDataChangeOfEndedScheduleLogsError(t *testing.T) {
	h := newHarness(t)
	h.ok(t, msg("s", 1, map[string]string{"id": "x", "type": "interval", "rule": "PT1H"}, "a"))
	h.ok(t, msg("s", 2, map[string]string{"id": "x", "action": "cancel"}, ""))
	logs := h.captureLogs()

	r := h.handle(t, msg("s", 3, map[string]string{"id": "x", "action": "put"}, "b"))[0]
	if r.Outcome != Discard || !errors.Is(r.Err, ErrScheduleEnded) {
		t.Fatalf("%v %v, want Discard with ErrScheduleEnded", r.Outcome, r.Err)
	}
	got := logs.entries(t, r.Err.Error())
	if len(got) != 1 || got[0]["level"] != "ERROR" || got[0]["action"] != contract.ActionPut {
		t.Fatalf("logged %v, want one ERROR with the action", got)
	}
}

func TestZoneOnlyInRuleIsAdopted(t *testing.T) {
	h := newHarness(t)
	logs := h.captureLogs()

	h.ok(t, msg("s", 1, map[string]string{
		"id": "x", "type": "rrule", "rule": "DTSTART;TZID=Europe/Madrid:20260105T090000\nFREQ=DAILY",
	}, ""))
	if tz := h.schedule(t, ScheduleKey("s", "x")).Rule.Timezone; tz != "Europe/Madrid" {
		t.Fatalf("stored timezone %q, want the DTSTART's", tz)
	}

	// Every change is visible at info.
	got := logs.entries(t, "definition registered")
	if len(got) != 1 || got[0]["level"] != "INFO" || got[0]["type"] != "rrule" || got[0]["timezone"] != "Europe/Madrid" || got[0]["action"] != contract.ActionCreate {
		t.Fatalf("logged %v, want one INFO with the type and action", got)
	}
}

func TestFloatingStartUsesTimezone(t *testing.T) {
	h := newHarness(t)
	h.ok(t, msg("s", 1, map[string]string{
		"id": "x", "type": "rrule", "timezone": "America/Santiago", "rule": "DTSTART=20260105T090000;FREQ=DAILY",
	}, ""))
	sch := h.schedule(t, ScheduleKey("s", "x"))
	if want := "DTSTART;TZID=America/Santiago:20260105T090000\nFREQ=DAILY"; sch.Rule.Expression != want {
		t.Fatalf("stored rule %q, want %q", sch.Rule.Expression, want)
	}
}

func TestStartConflictAndLocalAreDiscarded(t *testing.T) {
	h := newHarness(t)
	logs := h.captureLogs()
	cases := map[string]struct {
		rec  map[string]string
		attr string
	}{
		"start differs from DTSTART": {map[string]string{
			"id": "x", "type": "rrule", "rule": "DTSTART=20260105T090000Z;FREQ=DAILY", "start": "2026-01-06T09:00:00Z",
		}, contract.AttrStart},
		"Local timezone": {map[string]string{
			"id": "y", "type": "cron", "rule": "0 9 * * *", "timezone": "Local",
		}, contract.AttrTimezone},
	}
	for name, c := range cases {
		r := h.handle(t, msg("s", 1, c.rec, ""))[0]
		if r.Outcome != Discard || !errors.Is(r.Err, contract.ErrInvalid) {
			t.Errorf("%s: %v %v, want Discard with ErrInvalid", name, r.Outcome, r.Err)
			continue
		}
		if got := logs.entries(t, r.Err.Error()); len(got) != 1 || got[0]["attribute"] != c.attr {
			t.Errorf("%s: logged %v, want the attribute %s", name, got, c.attr)
		}
	}

	// The same time in both is no conflict.
	h.ok(t, msg("s", 2, map[string]string{
		"id": "z", "type": "rrule", "rule": "DTSTART=20260105T090000Z;FREQ=DAILY", "start": "2026-01-05T09:00:00Z",
	}, ""))
}
