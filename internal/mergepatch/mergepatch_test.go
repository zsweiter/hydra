package mergepatch

import (
	"errors"
	"testing"
)

// The examples of RFC 7386, appendix A, and a few more.
func TestApply(t *testing.T) {
	cases := []struct{ doc, patch, want string }{
		{`{"a":"b"}`, `{"a":"c"}`, `{"a":"c"}`},
		{`{"a":"b"}`, `{"b":"c"}`, `{"a":"b","b":"c"}`},
		{`{"a":"b"}`, `{"a":null}`, `{}`},
		{`{"a":"b","b":"c"}`, `{"a":null}`, `{"b":"c"}`},
		{`{"a":["b"]}`, `{"a":"c"}`, `{"a":"c"}`},
		{`{"a":"c"}`, `{"a":["b"]}`, `{"a":["b"]}`},
		{`{"a":{"b":"c"}}`, `{"a":{"b":"d","c":null}}`, `{"a":{"b":"d"}}`},
		{`{"a":[{"b":"c"}]}`, `{"a":[1]}`, `{"a":[1]}`},
		{`["a","b"]`, `["c","d"]`, `["c","d"]`},
		{`{"a":"b"}`, `["c"]`, `["c"]`},
		{`{"a":"foo"}`, `null`, `null`},
		{`{"a":"foo"}`, `"bar"`, `"bar"`},
		{`{"e":null}`, `{"a":1}`, `{"a":1,"e":null}`},
		{`[1,2]`, `{"a":"b","c":null}`, `{"a":"b"}`},
		{`{}`, `{"a":{"bb":{"ccc":null}}}`, `{"a":{"bb":{}}}`},
		{``, `{"a":1}`, `{"a":1}`},
		{`{"amount":12345678901234567890}`, `{"plan":"pro"}`, `{"amount":12345678901234567890,"plan":"pro"}`},
	}
	for _, c := range cases {
		got, err := Apply([]byte(c.doc), []byte(c.patch))
		if err != nil {
			t.Fatalf("Apply(%s, %s): %v", c.doc, c.patch, err)
		}
		if string(got) != c.want {
			t.Errorf("Apply(%s, %s) = %s, want %s", c.doc, c.patch, got, c.want)
		}
	}
}

func TestApplyRejectsNonJSON(t *testing.T) {
	for _, c := range []struct{ doc, patch string }{
		{`{"a":1}`, `not json`},
		{`{"a":1}`, `{"a":1} {"b":2}`},
		{"\x08\x96\x01", `{"a":1}`},
	} {
		if _, err := Apply([]byte(c.doc), []byte(c.patch)); !errors.Is(err, ErrNotJSON) {
			t.Errorf("Apply(%q, %q): err %v, want ErrNotJSON", c.doc, c.patch, err)
		}
	}
}
