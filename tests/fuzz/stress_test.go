package fuzz

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zsweiter/hydra/bridge"
)

// adversarialRule returns a rule string from a pool of shapes
// that stress the recurrence engine: valid, invalid and
// pathological mixed, as a hostile producer would send.
func adversarialRule(rng *rand.Rand) string {
	switch rng.Intn(8) {
	case 0:
		return "PT0.001S" // fastest possible interval
	case 1:
		return "PT1H"
	case 2:
		return "*/5 * * * *"
	case 3:
		return "FREQ=SECONDLY;COUNT=2"
	case 4:
		return strings.Repeat("* ", rng.Intn(64)) // arity chaos
	case 5:
		return "FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=30" // impossible date
	case 6:
		return "not a rule at all"
	default:
		return string([]byte{byte(rng.Intn(256))})
	}
}

// adversarialValue returns data for a recurrence attribute:
// mostly garbage, sometimes an injection attempt.
func adversarialValue(rng *rand.Rand) string {
	switch rng.Intn(10) {
	case 0:
		return ""
	case 1:
		return "\x00\r\n\t"
	case 2:
		return "schedule.loop"
	case 3:
		return "$(rm -rf /)"
	case 4:
		return "999999999999999999999999"
	case 5:
		return "Mars/Olympus"
	case 6:
		return "1.0"
	case 7:
		return strings.Repeat("A", 2048)
	default:
		return fmt.Sprintf("v%d", rng.Int())
	}
}

// TestStressAdversarialFlood floods the pipeline with mixed
// valid and hostile definitions from several goroutines, as
// real producers would on a compromised or buggy publisher.
// Requirements: the process survives, every message gets an
// outcome, and after the flood a valid definition still works
// (no corrupted shared state).
func TestStressAdversarialFlood(t *testing.T) {
	p := newPipeline(t)
	vers := newVersions()

	const workers = 8
	const perWorker = 250

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < perWorker; i++ {
				id := fmt.Sprintf("flood-%d-%d", w, i%50) // 50 schedules, 5 revisions each
				rec := map[string]string{"id": id}
				switch rng.Intn(4) {
				case 0:
					rec["type"], rec["rule"] = "cron", adversarialRule(rng)
				case 1:
					rec["type"], rec["rule"] = "rrule", adversarialRule(rng)
				case 2:
					rec["type"], rec["rule"] = "interval", adversarialRule(rng)
				default:
					rec["type"], rec["rule"] = "once", "PT10M"
				}
				for _, k := range []string{"action", "timezone", "misfire", "offset", "jitter", "count", "priority", "target"} {
					if rng.Intn(3) == 0 {
						rec[k] = adversarialValue(rng)
					}
				}
				var data []byte
				switch rng.Intn(3) {
				case 0:
					data = []byte(fmt.Sprintf(`{"n":%d}`, rng.Int()))
				case 1:
					data = []byte(adversarialValue(rng))
				default:
					data = make([]byte, rng.Intn(4096))
					rng.Read(data)
				}
				m := def(fmt.Sprintf("stress.%d", w), vers.next(id), rec, data)
				m.Time = time.Now()
				results := handleSafely(t, p.b, []bridge.Message{m}, 10*time.Second)
				for _, r := range results {
					switch r.Outcome {
					case bridge.Ack, bridge.Discard:
					default:
						errs <- fmt.Errorf("unexpected outcome %v: %v", r.Outcome, r.Err)
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// Canary: the pipeline must still process a known-good
	// schedule and publish its occurrence.
	canary := def("stress.canary", vers.next("canary"), map[string]string{
		"id": "canary", "type": "interval", "rule": "PT0.05S",
	}, []byte(`{"alive":true}`))
	canary.Time = time.Now()
	results := handleSafely(t, p.b, []bridge.Message{canary}, 5*time.Second)
	if !acked(results) {
		t.Fatalf("canary rejected after flood: %+v", results)
	}
	waitFor(t, 10*time.Second, func() bool {
		for _, m := range p.pub.snapshot() {
			if string(m.Data) == `{"alive":true}` {
				return true
			}
		}
		return false
	}, "canary occurrence never published after flood")
	if bad := occurrencesUnderPrefix(p.pub.snapshot()); len(bad) > 0 {
		t.Fatalf("flood produced occurrences under the definitions prefix: %v", bad[0].Subject)
	}
}

// TestStressHugePayloads submits definitions with bodies and
// attributes far past any sane size: the pipeline must bound
// its work, not balloon (a producer can stream megabytes per
// message).
func TestStressHugePayloads(t *testing.T) {
	p := newPipeline(t)
	huge := make([]byte, 2<<20) // 2 MiB body
	for i := range huge {
		huge[i] = byte(i)
	}
	longAttr := strings.Repeat("T", 1<<16)

	for i, body := range [][]byte{huge, nil, []byte(""), huge[:1]} {
		rec := map[string]string{"id": fmt.Sprintf("huge-%d", i), "type": "once", "rule": "PT10M", "priority": longAttr}
		m := def("stress.huge", int64(i+1), rec, body)
		m.Time = time.Now()
		results := handleSafely(t, p.b, []bridge.Message{m}, 10*time.Second)
		if !acked(results) && !anyDiscarded(results) {
			t.Fatalf("case %d: neither handled nor rejected: %+v", i, results)
		}
	}
}

// TestStressScheduleExplosion registers a few thousand distinct
// schedules in one batch: scheduling services window schedules
// in memory, so a hostile producer must not be able to pin the
// process by creating schedules faster than it can fire them.
func TestStressScheduleExplosion(t *testing.T) {
	p := newPipeline(t)
	const n = 2000
	msgs := make([]bridge.Message, 0, n)
	for i := 0; i < n; i++ {
		rec := map[string]string{
			"id": fmt.Sprintf("boom-%d", i), "type": "interval", "rule": "PT0.001S",
		}
		m := def(fmt.Sprintf("explode.%d", i%16), int64(i+1), rec, []byte("{}"))
		m.Time = time.Now()
		msgs = append(msgs, m)
	}
	results := handleSafely(t, p.b, msgs, 30*time.Second)
	if len(results) != n {
		t.Fatalf("results %d, want %d", len(results), n)
	}
	// All must be settled (acked); a retry storm would be a finding.
	for i, r := range results {
		if r.Outcome != bridge.Ack {
			t.Fatalf("schedule %d outcome %v err %v", i, r.Outcome, r.Err)
		}
	}
	// The scheduler must keep answering: stats round trip.
	if st := p.svc.Stats(); st.Loaded < 0 {
		t.Fatalf("Stats after explosion: %+v", st)
	}
}
