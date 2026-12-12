package codec

import (
	"encoding/json"
	"maps"
	"testing"
)

var samples = []map[string]string{
	nil,
	{},
	{"a": "1"},
	{"z": "last", "a": "first", "m": "<b>&amp;</b>", "uni": "ñandú ✓", "ctl": "tab\there\nnl\x01", "q": `"quoted" \ back`},
	{"bridge.state_version": "42", "bridge.template": "0,2;ce-type,com.example", "bridge.fingerprint": "f00d"},
}

// TestMarshalMapMatchesJSON checks that the output decodes, with
// encoding/json, to the map encoded, so rows written before this
// codec and after it read the same.
func TestMarshalMapMatchesJSON(t *testing.T) {
	for _, m := range samples {
		s := MarshalMap(m)
		var got map[string]string
		if err := json.Unmarshal([]byte(s), &got); err != nil {
			t.Fatalf("%q does not decode: %v", s, err)
		}
		if !maps.Equal(got, m) {
			t.Fatalf("%q decodes to %v, want %v", s, got, m)
		}
		if back := UnmarshalMap(s); !maps.Equal(back, m) || back == nil {
			t.Fatalf("UnmarshalMap(%q) = %v", s, back)
		}
		old, _ := json.Marshal(m)
		if back := UnmarshalMap(string(old)); !maps.Equal(back, m) {
			t.Fatalf("UnmarshalMap(%s) = %v", old, back)
		}
	}
}

func FuzzMarshalMap(f *testing.F) {
	f.Add("k", "v", "k2", "<&>\x00\xff")
	f.Fuzz(func(t *testing.T, k1, v1, k2, v2 string) {
		m := map[string]string{k1: v1, k2: v2}
		var got map[string]string
		if err := json.Unmarshal([]byte(MarshalMap(m)), &got); err != nil {
			t.Fatal(err)
		}
		want, _ := json.Marshal(m)
		var ref map[string]string
		if err := json.Unmarshal(want, &ref); err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(got, ref) {
			t.Fatalf("got %v, json.Marshal gives %v", got, ref)
		}
	})
}

func BenchmarkMarshalMap(b *testing.B) {
	m := samples[4]
	b.Run("codec", func(b *testing.B) {
		for b.Loop() {
			MarshalMap(m)
		}
	})
	b.Run("json", func(b *testing.B) {
		for b.Loop() {
			bs, _ := json.Marshal(m)
			_ = string(bs)
		}
	})
}
