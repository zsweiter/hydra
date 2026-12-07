package fuzz

import (
	"strings"
	"testing"

	"github.com/zsweiter/hydra/contract"
)

// Hostile attribute values producers may send on purpose or by
// accident: control characters, unicode confusables, injection
// payloads, absurd lengths.
var hostileStrings = []string{
	"", "\x00", "\r\n", "\n", "\t", " ",
	"'; DROP TABLE schedules; --", "$(whoami)", "`id`", "${jndi:ldap://x}",
	"../../etc/passwd", "C:\\windows\\system32", "schedule.self.loop",
	"a*>", "schedule.>", "\u202Eevil", "ＰＴ１Ｓ", "\u0661", "é́́",
	"PT0.000000001S", "PT9223372036854775808S", "P1e999", "PNaNS",
	"1.0", strings.Repeat("A", 4096), "\xff\xfe", "PT-\x00S",
}

// FuzzParseDefinition attacks the wire contract with arbitrary
// attribute values. Whatever it accepts must round trip: a
// definition that parses but cannot be re-encoded would corrupt
// every restart that replays it from the broker.
func FuzzParseDefinition(f *testing.F) {
	seeds := []string{
		"create", "replace", "put", "patch", "rollback", "pause", "resume",
		"cancel", "delete", "PUT", "CREATE", "create ", " create",
		"cron", "rrule", "interval", "once", "CRON", "once ", "",
	}
	for _, s := range seeds {
		f.Add(s, s, s, s, s, s, s, s, s, s, s, s, s)
	}
	f.Fuzz(func(t *testing.T, action, id, typ, rule, tz, misfire, offset, jitter, start, end, count, prio, target string) {
		attrs := map[string]string{
			contract.AttrSpecVersion: contract.SpecVersion,
			contract.AttrID:          id,
			contract.AttrSource:      "/fuzz",
			contract.AttrType:        "t",
			contract.AttrAction:      action,
			contract.AttrRecID:       id,
			contract.AttrRecType:     typ,
			contract.AttrRule:        rule,
			contract.AttrTimezone:    tz,
			contract.AttrMisfire:     misfire,
			contract.AttrOffset:      offset,
			contract.AttrJitter:      jitter,
			contract.AttrStart:       start,
			contract.AttrEnd:         end,
			contract.AttrCount:       count,
			contract.AttrPriority:    prio,
			contract.AttrTarget:      target,
		}
		d, err := contract.ParseDefinition(attrs)
		if err != nil {
			return
		}
		if d == nil {
			t.Fatal("ParseDefinition returned nil, nil")
		}
		// Accepted actions must belong to the documented set.
		switch d.Action {
		case contract.ActionCreate, contract.ActionReplace, contract.ActionPause,
			contract.ActionResume, contract.ActionCancel, contract.ActionDelete,
			contract.ActionPut, contract.ActionPatch, contract.ActionRollback:
		default:
			t.Fatalf("accepted unknown action %q", d.Action)
		}
		// A definition that parses must re-encode and parse again
		// unchanged: parsers that accept what their encoder cannot
		// produce corrupt persisted state on replay.
		a, err := d.Attributes()
		if err != nil {
			t.Fatalf("valid definition does not re-encode: %v (%+v)", err, d)
		}
		a[contract.AttrSpecVersion] = contract.SpecVersion
		a[contract.AttrID] = "e"
		a[contract.AttrSource] = "/fuzz"
		a[contract.AttrType] = "t"
		d2, err := contract.ParseDefinition(a)
		if err != nil {
			t.Fatalf("round trip rejected: %v\nattrs %v", err, a)
		}
		if d2.Action != d.Action || d2.Rule != d.Rule || d2.Count != d.Count ||
			d2.Offset != d.Offset || d2.Jitter != d.Jitter || d2.Target != d.Target {
			t.Fatalf("round trip changed %+v -> %+v", d, d2)
		}
	})
}

// FuzzParseOccurrence attacks the occurrence parser: its output
// is trusted to look up and advance schedules, so garbage must
// never yield a plausible occurrence.
func FuzzParseOccurrence(f *testing.F) {
	for _, s := range hostileStrings {
		f.Add(s, "2026-01-01T00:00:00Z", "3", "tr")
	}
	f.Add("s", "not-a-time", "0", "")
	f.Add("s", "2026-01-01T00:00:00", "9223372036854775808", "")
	f.Fuzz(func(t *testing.T, s, at, rev, tr string) {
		occ, _, err := contract.ParseOccurrence(map[string]string{
			contract.AttrSchedule:   s,
			contract.AttrOccurrence: at,
			contract.AttrRevision:   rev,
			contract.AttrTrace:      tr,
		})
		if err != nil {
			return
		}
		_ = occ
	})
}

// FuzzParseDuration replays the overflow corpus plus hostile
// inputs. A sign flip or an overflow wrap schedules occurrences
// a decade early or late.
func FuzzParseDuration(f *testing.F) {
	for _, s := range []string{
		"PT30S", "PT1H30M", "P1DT12H", "P2W", "-PT5M", "PT0.5S", "P1Y",
		"PT", "PNaNS", "PT9223372036.854775808S", "-PT9223372036.854775808S",
		"P1e999", "PT-1S", "P", "PT.5S", "PT1H1H", "ＰＴ１Ｓ", "PT\u0661S",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d, err := contract.ParseDuration(s)
		if err != nil {
			return
		}
		// The sign of the input must survive: negating a near-max
		// duration by arithmetic must not wrap it.
		if (len(s) > 0 && s[0] == '-') != (d < 0) && d != 0 {
			t.Fatalf("%q -> %v: sign flipped (overflow)", s, d)
		}
		back, err := contract.ParseDuration(contract.FormatDuration(d))
		if err != nil || back != d {
			t.Fatalf("%q -> %v -> %q -> %v, %v", s, d, contract.FormatDuration(d), back, err)
		}
	})
}

// FuzzBindingAttribute attacks the header/attribute mapping:
// CloudEvents headers are attacker-controlled on every broker.
// Prefix confusion (ce-ce-, case tricks, the content-type
// special case) can forge or mask attributes.
func FuzzBindingAttribute(f *testing.F) {
	for _, binding := range []contract.Binding{contract.NATS, contract.Kafka} {
		for _, s := range hostileStrings {
			f.Add(binding.Prefix, s)
		}
	}
	f.Add("ce-", "ce-")
	f.Add("ce-", "ce-ce-id")
	f.Add("ce-", "CONTENT-TYPE")
	f.Add("ce-", "Content-Type")
	f.Add("ce-", "ce-CONTENT-TYPE")
	f.Fuzz(func(t *testing.T, prefix, header string) {
		b := contract.Binding{Prefix: prefix}
		name, ok := b.Attribute(header)
		if !ok {
			return
		}
		if name == "" {
			t.Fatalf("header %q accepted with empty attribute name", header)
		}
		h := b.Header(name)
		if !strings.EqualFold(h, header) && h != header {
			// A header must map back to the attribute it came from.
			round, ok2 := b.Attribute(h)
			if !ok2 || round != name {
				t.Fatalf("header %q -> %q -> header %q -> %q (want %q)", header, name, h, round, name)
			}
		}
	})
}
