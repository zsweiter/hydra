package contract

import (
	"testing"
	"time"
)

func FuzzParseDuration(f *testing.F) {
	for _, s := range []string{"PT30S", "PT1H30M", "P1DT12H", "P2W", "-PT5M", "PT0.5S", "P1Y", "PT", "PNaNS", "PT9223372036.854775808S"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d, err := ParseDuration(s)
		if err != nil {
			return
		}
		if (s[0] == '-') != (d < 0) && d != 0 {
			t.Fatalf("%q -> %v: sign flipped (overflow)", s, d)
		}
		back, err := ParseDuration(FormatDuration(d))
		if err != nil || back != d {
			t.Fatalf("%q -> %v -> %q -> %v, %v", s, d, FormatDuration(d), back, err)
		}
	})
}

func FuzzFormatDuration(f *testing.F) {
	f.Add(int64(0))
	f.Add(int64(1))
	f.Add(int64(-1))
	f.Add(int64(1<<63 - 1))
	f.Add(int64(-1 << 63))
	f.Fuzz(func(t *testing.T, n int64) {
		d := time.Duration(n)
		s := FormatDuration(d)
		back, err := ParseDuration(s)
		if err != nil || back != d {
			t.Fatalf("%d -> %q -> %d, %v", n, s, back, err)
		}
	})
}

func FuzzParseDefinition(f *testing.F) {
	f.Add("create", "id-1", "cron", "*/5 * * * *", "UTC", "", "PT1S", "", "2026-01-01T00:00:00Z", "", "3", "1")
	f.Add("replace", "x", "rrule", "FREQ=DAILY;COUNT=3", "America/Santiago", "catchup", "", "PT5S", "", "", "", "")
	f.Add("", "", "once", "PT10M", "", "skip", "-PT1M", "", "", "", "", "")
	f.Add("create", "id", "interval", "PT0.001S", "", "", "", "", "", "", "-1", "999999999999")
	f.Fuzz(func(t *testing.T, action, id, typ, rule, tz, misfire, offset, jitter, start, end, count, prio string) {
		attrs := map[string]string{
			AttrSpecVersion: SpecVersion, AttrID: "e", AttrSource: "/s", AttrType: "t",
			AttrAction: action, AttrRecID: id, AttrRecType: typ, AttrRule: rule, AttrTimezone: tz,
			AttrMisfire: misfire, AttrOffset: offset, AttrJitter: jitter, AttrStart: start, AttrEnd: end,
			AttrCount: count, AttrPriority: prio,
		}
		d, err := ParseDefinition(attrs)
		if err != nil {
			return
		}
		a, err := d.Attributes()
		if err != nil {
			t.Fatalf("valid definition does not re-encode: %v (%+v)", err, d)
		}
		for k, v := range map[string]string{AttrSpecVersion: SpecVersion, AttrID: "e", AttrSource: "/s", AttrType: "t"} {
			a[k] = v
		}
		d2, err := ParseDefinition(a)
		if err != nil {
			t.Fatalf("round trip rejected: %v\nattrs %v", err, a)
		}
		if d2.Rule != d.Rule || d2.Count != d.Count || d2.Offset != d.Offset || d2.Jitter != d.Jitter {
			t.Fatalf("round trip changed %+v -> %+v", d, d2)
		}
	})
}

func FuzzParseOccurrence(f *testing.F) {
	f.Add("s", "2026-01-01T00:00:00Z", "3", "tr")
	f.Fuzz(func(t *testing.T, s, at, rev, tr string) {
		_, _, _ = ParseOccurrence(map[string]string{AttrSchedule: s, AttrOccurrence: at, AttrRevision: rev, AttrTrace: tr})
	})
}
