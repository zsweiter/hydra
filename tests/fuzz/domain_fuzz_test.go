package fuzz

import (
	"strings"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
)

// FuzzIDRoundTrip attacks ULID parsing: the ID is the primary
// key of every store, so what parses must survive encode/decode
// cycles (hex, JSON, SQL scan) bit for bit.
func FuzzIDRoundTrip(f *testing.F) {
	for _, s := range []string{
		"01ARZ3NDEKTSV4RRFFQ69G5FAV", "01arz3ndektsv4rrffq69g5fav",
		"7ZZZZZZZZZZZZZZZZZZZZZZZZZ", "00000000000000000000000000",
		"", "0", strings.Repeat("0", 27), strings.Repeat("F", 32),
		"'; DROP TABLE jobs; --", "\x00\x01", "01ARZ3NDEKTSV4RRFFQ69G5FAV\x00",
		"zzzzzzzzzzzzzzzzzzzzzzzzzz", "IIIIIIIIIIIIIIIIIIIIIIIIII", // Crockford-adjacent abuse
		"7ZZZZZZZZZZZZZZZZZZZZZZZZZ0",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		id, err := domain.Parse(s)
		if err != nil {
			return
		}
		// Hex form must parse back to the same ID...
		id2, err := domain.Parse(id.String())
		if err != nil {
			t.Fatalf("%q: String() %q does not parse back: %v", s, id.String(), err)
		}
		if id2 != id {
			t.Fatalf("%q: String() %q parses back to %v, want %v", s, id.String(), id2, id)
		}
		// ...and JSON round trip must be faithful.
		b, err := (&id).MarshalJSON()
		if err != nil {
			t.Fatalf("%q: MarshalJSON: %v", s, err)
		}
		var id3 domain.ID
		if err := id3.UnmarshalJSON(b); err != nil || id3 != id {
			t.Fatalf("%q: JSON round trip: %v vs %v, err %v", s, id3, id, err)
		}
	})
}

// FuzzIDScan attacks the SQL scanner: store drivers hand it
// arbitrary column values, including values a hostile producer
// planted to break out of a parameterised query. It must error,
// never corrupt or panic.
func FuzzIDScan(f *testing.F) {
	for _, s := range hostileStrings {
		f.Add(s, 1, true)
	}
	f.Fuzz(func(t *testing.T, s string, n int, useBytes bool) {
		var id domain.ID

		var value any
		if useBytes {
			value = []byte(s)
		} else {
			value = s
		}
		if err := id.Scan(value); err != nil {
			// On error the ID must stay zero: a half-parsed value
			// would silently corrupt lookups.
			if !id.IsZero() {
				t.Fatalf("Scan(%q) failed but left %v", s, id)
			}
		}
		if err := id.Scan(n); err == nil {
			t.Fatalf("Scan accepted int %d", n)
		}
		if err := id.Scan(nil); err != nil || !id.IsZero() {
			t.Fatalf("Scan(nil): %v, id %v (want zero, no error)", err, id)
		}
		// Value must always yield a plain string for the driver.
		if v, err := id.Value(); err != nil {
			t.Fatalf("Value: %v", err)
		} else if _, ok := v.(string); !ok {
			t.Fatalf("Value returned %T, want string", v)
		}
	})
}

// FuzzScheduleRuleValidate attacks schedule validation: a rule
// that validates must be schedulable (positive interval, sane
// boundaries), or the scheduler will busy-loop or panic later.
func FuzzScheduleRuleValidate(f *testing.F) {
	f.Add("cron", "* * * * *", int64(0), int64(0), int64(0), int64(0))
	f.Add("rrule", "", int64(0), int64(0), int64(0), int64(0))
	f.Add("interval", "", int64(-1), int64(1), int64(0), int64(0))
	f.Add("interval", "", int64(1<<63-1), int64(1<<63-1), int64(0), int64(1<<63-1))
	f.Add("once", "FREQ=DAILY", int64(0), int64(0), int64(0), int64(0))
	f.Add("once", "", int64(0), int64(0), int64(0), int64(0))
	f.Fuzz(func(t *testing.T, typ, expr string, nanos, ms, startUnix, offsetNanos int64) {
		r := domain.ScheduleRule{
			Type:          domain.ScheduleType(typ), // includes unknown types
			Expression:    expr,
			IntervalNanos: nanos,
			IntervalMs:    ms,
			Offset:        time.Duration(offsetNanos),
		}
		if startUnix != 0 {
			at := time.Unix(startUnix, 0)
			r.StartAt = &at
			end := at.Add(-time.Second)
			if startUnix%2 == 0 {
				r.EndAt = &end // half the seeds have inverted boundaries
			}
		}
		err := r.Validate()
		if err != nil {
			return
		}
		switch r.Type {
		case domain.ScheduleInterval:
			if r.IntervalNanos <= 0 && r.IntervalMs <= 0 {
				t.Fatalf("validated interval rule with nanos %d ms %d", r.IntervalNanos, r.IntervalMs)
			}
		case domain.ScheduleOnce:
			if r.StartAt == nil {
				t.Fatal("validated once rule without a start time")
			}
		case domain.ScheduleCron, domain.ScheduleRRule:
			if r.Expression == "" {
				t.Fatalf("validated %s rule with empty expression", r.Type)
			}
		default:
			t.Fatalf("validated unsupported type %q", r.Type)
		}
		// String must never panic on a validated rule.
		_ = r.String()
	})
}

// FuzzScheduleShards re-checks the partitioning invariant with
// hostile owner and shard inputs: shards must always be covered
// exactly once by their owners.
func FuzzScheduleShards(f *testing.F) {
	f.Add("abc", "m1", "m2", true)
	f.Add("", "", "", false)
	f.Add("\x00\xff", "a", "a", false)
	f.Fuzz(func(t *testing.T, id, a, b string, subset bool) {
		if s := domain.ScheduleShard(id); s < 0 || s >= 256 {
			t.Fatalf("shard %d out of range", s)
		}
		if subset || a == b {
			return
		}
		owners := []string{a, b}
		owned := domain.OwnedShards(a, owners)
		other := domain.OwnedShards(b, owners)
		seen := map[int]bool{}
		for _, s := range append(append([]int(nil), owned...), other...) {
			if seen[s] {
				t.Fatalf("shard %d owned twice", s)
			}
			seen[s] = true
		}
		if len(seen) != 256 {
			t.Fatalf("partition covers %d shards, want 256", len(seen))
		}
	})
}
