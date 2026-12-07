package fuzz

import (
	"strings"
	"testing"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
)

// FuzzBridgeHandle drives the whole definition pipeline with
// arbitrary subjects, actions, ids, rules, timezones and
// targets, including the routing-sensitive fields. Every input
// must produce a bounded result: no panic, no hang, no half
// applied state, and no occurrence ever published under the
// definitions prefix (that would loop back as a definition).
func FuzzBridgeHandle(f *testing.F) {
	f.Add("billing", "create", "a", "cron", "*/5 * * * *", "UTC", "", "", "", "", "", "target.out", "{}")
	f.Add("payments.charge", "replace", "a#1", "rrule", "FREQ=SECONDLY;COUNT=2", "", "catchup", "", "", "", "2", "", "{}")
	f.Add("", "delete", "a", "", "", "", "", "", "", "", "", "", "{}")
	f.Add("x", "pause", "a", "", "", "", "", "", "", "", "", "", "{}")
	f.Add("x", "put", "a", "", "", "", "", "", "", "", "", "", "{\"v\":1}")
	f.Add("x", "patch", "a", "", "", "", "", "", "", "", "", "", "[1,2,3]")
	f.Add("x", "put", "a", "", "", "", "", "", "", "", "", "", "not json")
	f.Add("x", "resume", "missing", "", "", "", "", "", "", "", "", "", "{}")
	f.Add("x", "cancel", "a", "", "", "", "", "", "", "", "", "", "{}")
	f.Add("x", "create", "a", "once", "PT10M", "", "", "", "", "", "", "", "{}")
	f.Add("x", "create", "a", "once", "not a time", "", "", "", "", "", "", "", "{}")
	f.Add("x", "create", "a", "interval", "PT0.001S", "", "", "-PT1H", "PT1S", "3", "", "", "{}")
	f.Add("x", "create", "", "interval", "PT1H", "", "", "", "", "", "", "", "{}")
	f.Add("x", "create", "a", "cron", "TZ=UTC 0 0 * * *", "", "", "", "", "", "", "", "{}")
	f.Add("x", "create", "a", "bogus", "rule", "", "", "", "", "", "", "", "{}")
	f.Add("x", "create", "a", "interval", "PT1H", "Mars/Olympus", "", "", "", "", "", "", "{}")
	f.Add("x", "create", "a", "interval", "PT1H", "", "", "", "", "", "", "schedule.self", "{}")
	f.Fuzz(func(t *testing.T, subject, action, id, typ, rule, tz, misfire, offset, jitter, count, prio, target, data string) {
		if len(data) > 64*1024 {
			data = data[:64*1024] // fuzz generates multi-MB strings; cap the body
		}
		p := newPipeline(t)
		rec := map[string]string{"action": action, "id": id, "type": typ, "rule": rule,
			"timezone": tz, "misfire": misfire, "offset": offset, "jitter": jitter,
			"count": count, "priority": prio, "target": target}
		for k, v := range rec {
			if v == "" {
				delete(rec, k)
			}
		}
		m := def(subject, 1, rec, []byte(data))
		m.Time = time.Now()
		results := handleSafely(t, p.b, []bridge.Message{m, m}, 5*time.Second)
		if len(results) != 2 {
			t.Fatalf("results %d", len(results))
		}
		// Duplicates of one message must not half apply: either
		// both are settled or the invalid one is discarded.
		for i, r := range results {
			if r.Err != nil && r.Outcome == bridge.Ack {
				t.Fatalf("result %d: acknowledged with error %v", i, r.Err)
			}
		}
		// The one exploitable routing outcome: occurrences on the
		// definitions prefix would be consumed as definitions and
		// can loop or shadow schedules.
		if bad := occurrencesUnderPrefix(p.pub.snapshot()); len(bad) > 0 {
			t.Fatalf("occurrences published under the definitions prefix: %v", bad[0].Subject)
		}
	})
}

// TestTargetCannotLoopBack pins the prefix-escape guard: a
// target under the definitions prefix would turn occurrences
// into definitions and loop forever.
func TestTargetCannotLoopBack(t *testing.T) {
	for _, target := range []string{
		"schedule.loop", "schedule.>", "schedule.a.b",
		"schedule.loop*", " schedule.loop", "schedule.loop ",
	} {
		t.Run(target, func(t *testing.T) {
			p := newPipeline(t)
			m := def("billing", 1, map[string]string{
				"id": "loop-" + strings.ReplaceAll(target, " ", "-"), "type": "interval", "rule": "PT1H", "target": target,
			}, []byte("{}"))
			m.Time = time.Now()
			results := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second)
			if acked(results) {
				t.Fatalf("target %q accepted: occurrences would re-enter as definitions", target)
			}
			if !anyDiscarded(results) {
				t.Fatalf("target %q: not acknowledged and not discarded, outcome %v", target, results[0].Outcome)
			}
		})
	}
}

// TestTargetWildcardPoison pins the fix for F-2: targets the
// broker would reject (wildcards, whitespace, empty tokens)
// must be discarded at the bridge, not accepted and retried
// forever as poison schedules.
func TestTargetWildcardPoison(t *testing.T) {
	bad := []string{
		"poisoned*bad", "a*>", "with space", "tab\tsubject", "nl\r\nsubject",
		"leading.", "trailing.", "a..b", ".", "\x00nul",
	}
	for _, target := range bad {
		t.Run(target, func(t *testing.T) {
			p := newPipeline(t)
			m := def("billing", 1, map[string]string{
				"id": "poison", "type": "interval", "rule": "PT1H", "target": target,
			}, []byte("{}"))
			m.Time = time.Now()
			results := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second)
			if !anyDiscarded(results) {
				t.Fatalf("target %q accepted: publish would fail forever (poison schedule)", target)
			}
			if p.pub.attemptCount() != 0 {
				t.Fatalf("target %q reached the publisher", target)
			}
		})
	}
	// Valid targets still work.
	p := newPipeline(t)
	m := def("billing", 1, map[string]string{
		"id": "good", "type": "interval", "rule": "PT0.05S", "target": "out.ok.topic",
	}, []byte("{}"))
	m.Time = time.Now()
	if results := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second); !acked(results) {
		t.Fatalf("valid target rejected: %+v", results)
	}
	waitFor(t, 10*time.Second, func() bool { return p.pub.count() > 0 }, "occurrence never published")
}

// TestScheduleKeyInjective pins the key format: for valid
// subjects and ids (no '|', no surrounding whitespace) distinct
// pairs must map to distinct keys, so one schedule cannot
// shadow another (finding F-1, fixed in contract.ParseDefinition
// and bridge read).
func TestScheduleKeyInjective(t *testing.T) {
	pairs := [][2][2]string{
		{{"a|b", "c"}, {"a", "b|c"}}, // collide: both invalid inputs now
		{{"payments.charge", "sub-1"}, {"payments", "charge|sub-1"}},
		{{"x", "id"}, {"x|", "id"}}, {{"", "id"}, {"x", "|id"}},
		{{"x", "id"}, {"x ", "id"}},
	}
	// Every entry here is either rejected or injective.
	valid := func(subject, id string) bool {
		return !strings.Contains(subject, "|") && !strings.Contains(id, "|") &&
			id != "" && id == strings.TrimSpace(id)
	}
	for _, pair := range pairs {
		a, b := pair[0], pair[1]
		for _, p := range [][2]string{a, b} {
			if !valid(p[0], p[1]) {
				continue // rejected by contract/bridge before keying
			}
		}
		if valid(a[0], a[1]) && valid(b[0], b[1]) {
			ka, kb := bridge.ScheduleKey(a[0], a[1]), bridge.ScheduleKey(b[0], b[1])
			if ka == kb {
				t.Fatalf("valid pairs (%q,%q) and (%q,%q) share key %q", a[0], a[1], b[0], b[1], ka)
			}
		}
	}
}

// TestIDWithPipeRejected pins the id charset: "|" in the id
// would collide with the subject|id join (finding F-1).
func TestIDWithPipeRejected(t *testing.T) {
	for _, id := range []string{"a|b", "|", "sub|1"} {
		_, err := contract.ParseDefinition(map[string]string{
			"specversion": "1.0", "id": "e", "source": "/s", "type": "t",
			"recurrenceid": id, "recurrencetype": "interval", "recurrencerule": "PT1H",
		})
		if err == nil {
			t.Fatalf("id %q accepted", id)
		}
	}
	// An id with surrounding whitespace collides with its
	// trimmed spelling in the key.
	_, err := contract.ParseDefinition(map[string]string{
		"specversion": "1.0", "id": "e", "source": "/s", "type": "t",
		"recurrenceid": " id ", "recurrencetype": "interval", "recurrencerule": "PT1H",
	})
	if err == nil {
		t.Fatal("padded id accepted: it collides with its trimmed spelling")
	}
}

// TestOccurrenceHeadersFixedNames checks that published
// occurrences only ever carry header names derived from the
// binding: a definition's hostile id or target must not invent
// headers (injection into the broker transport).
func TestOccurrenceHeadersFixedNames(t *testing.T) {
	p := newPipeline(t)
	// CRLF inside the id: not edge whitespace, so the contract
	// accepts it and it travels into the occurrence's
	// hydraschedule attribute.
	evil := "x\r\nSet-Cookie: pwned"
	m := def("billing", 1, map[string]string{
		"id": evil, "type": "interval", "rule": "PT0.05S",
	}, []byte("{}"))
	m.Time = time.Now()
	handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second)
	waitFor(t, 5*time.Second, func() bool { return p.pub.count() > 0 }, "occurrence never published")
	for _, occ := range p.pub.snapshot() {
		for k := range occ.Header {
			if strings.ContainsAny(k, "\r\n\x00") {
				t.Fatalf("published header name with control characters: %q", k)
			}
		}
	}
}
