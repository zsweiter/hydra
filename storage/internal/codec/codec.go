// Package codec holds the encodings the SQL and Redis stores
// share, so a value written by one reads back the same in all.
package codec

import (
	"encoding/json"
	"encoding/json/jsontext"
	"slices"
)

// MarshalMap encodes metadata as a JSON object with sorted keys,
// as json.Marshal does, without its reflection: metadata is
// encoded on every schedule and job saved. Invalid UTF-8 is
// replaced, as json.Marshal replaces it.
func MarshalMap(m map[string]string) string {
	if m == nil {
		return "null"
	}
	keys := make([]string, 0, len(m))
	size := 2
	for k, v := range m {
		keys = append(keys, k)
		size += len(k) + len(v) + 6
	}
	slices.Sort(keys)

	b := make([]byte, 0, size)
	b = append(b, '{')
	for i, k := range keys {
		if i > 0 {
			b = append(b, ',')
		}
		b, _ = jsontext.AppendQuote(b, k)
		b = append(b, ':')
		b, _ = jsontext.AppendQuote(b, m[k])
	}
	b = append(b, '}')
	return string(b)
}

// UnmarshalMap decodes what MarshalMap encodes. Anything else,
// including an empty string or "null", is an empty map:
// metadata is never nil once loaded.
func UnmarshalMap(s string) map[string]string {
	m := make(map[string]string)
	if s == "" || s == "null" || s == "{}" {
		return m
	}
	_ = json.Unmarshal([]byte(s), &m)
	return m
}
