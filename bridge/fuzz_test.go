package bridge

import (
	"context"
	"testing"
	"time"

	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage/memory"
)

func FuzzDecodeTemplate(f *testing.F) {
	f.Add(encodeTemplate(Header{"a": {"1", "2"}, "b": {""}}), 2)
	f.Add("0,0;", 0)
	f.Add("1,1;1:a1;1:x", 1)
	f.Fuzz(func(t *testing.T, s string, extra int) {
		if extra < 0 || extra > 64 {
			return
		}
		h, slots, err := decodeTemplate(s, extra)
		if err != nil {
			return
		}
		if len(slots) != extra {
			t.Fatalf("slots %d want %d", len(slots), extra)
		}
		if enc := encodeTemplate(h); enc != s {
			// non-canonical inputs (unsorted, leading zeros) are fine, but they must decode equal
			h2, _, err := decodeTemplate(enc, 0)
			if err != nil || len(h2) != len(h) {
				t.Fatalf("re-encode mismatch %q -> %q", s, enc)
			}
		}
	})
}

func FuzzTemplateRoundTrip(f *testing.F) {
	f.Add("k", "v", "k2", "v2", "\x00;:,")
	f.Fuzz(func(t *testing.T, k1, v1, k2, v2, v3 string) {
		h := Header{k1: {v1, v3}, k2: {v2}}
		h2, _, err := decodeTemplate(encodeTemplate(h), 1)
		if err != nil {
			t.Fatal(err)
		}
		for k, vs := range h {
			if len(h2[k]) != len(vs) {
				t.Fatalf("key %q: %v vs %v", k, vs, h2[k])
			}
			for i := range vs {
				if h2[k][i] != vs[i] {
					t.Fatalf("key %q: %v vs %v", k, vs, h2[k])
				}
			}
		}
	})
}

// FuzzHandle drives the whole bridge (contract parsing, rule
// compilation, revision/lifecycle logic and the scheduler) with
// arbitrary definitions. It must never panic or hang.
func FuzzHandle(f *testing.F) {
	f.Add("create", "a", "cron", "*/5 * * * *", "UTC", "", "", "", "")
	f.Add("create", "a", "rrule", "FREQ=SECONDLY;INTERVAL=1;COUNT=2", "", "catchup", "", "", "")
	f.Add("replace", "a", "interval", "PT0.01S", "", "", "-PT1H", "PT1S", "3")
	f.Add("create", "a", "once", "2000-01-01T00:00:00Z", "", "catchup", "", "", "")
	f.Add("delete", "a", "", "", "", "", "", "", "")
	f.Add("create", "a#1", "interval", "P1D", "Mars/Olympus", "", "", "", "")
	pub := &fakePublisher{fail: map[string]int{}}
	store := memory.New()
	b := New(pub)
	svc, err := scheduling.New(scheduling.Config{Store: store, Deliver: b.Deliver})
	if err != nil {
		f.Fatal(err)
	}
	b.Register(svc)
	if err := svc.Start(context.Background()); err != nil {
		f.Fatal(err)
	}
	var ver int64
	f.Fuzz(func(t *testing.T, action, id, typ, rule, tz, misfire, offset, jitter, count string) {
		ver++
		rec := map[string]string{"action": action, "id": id, "type": typ, "rule": rule, "timezone": tz,
			"misfire": misfire, "offset": offset, "jitter": jitter, "count": count}
		for k, v := range rec {
			if v == "" {
				delete(rec, k)
			}
		}
		m := msg("fuzz.subject", ver, rec, "body")
		m.Time = time.Now()
		done := make(chan []Result, 1)
		go func() { done <- b.Handle(context.Background(), []Message{m, m}) }()
		select {
		case r := <-done:
			if len(r) != 2 {
				t.Fatalf("results %d", len(r))
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("Handle hung on %v", rec)
		}
	})
}
