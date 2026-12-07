// Package mergepatch applies JSON Merge Patches (RFC 7386).
// The standard library has no equivalent.
package mergepatch

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// ErrNotJSON reports a document or patch that is not JSON.
var ErrNotJSON = errors.New("not JSON")

// Apply returns doc with patch merged into it, as RFC 7386
// defines: members of a patch object replace those of doc, a
// null member removes one, and a patch that is not an object
// replaces doc whole. An empty doc is merged as null. Numbers
// keep their digits; the result is re-encoded, with object
// members sorted by name.
func Apply(doc, patch []byte) ([]byte, error) {
	p, err := decode(patch)
	if err != nil {
		return nil, fmt.Errorf("merge patch: %w", err)
	}

	var d any
	if len(bytes.TrimSpace(doc)) > 0 {
		if d, err = decode(doc); err != nil {
			return nil, fmt.Errorf("document: %w", err)
		}
	}

	return json.Marshal(merge(d, p))
}

func merge(doc, patch any) any {
	po, ok := patch.(map[string]any)
	if !ok {
		return patch
	}

	do, ok := doc.(map[string]any)
	if !ok {
		do = map[string]any{}
	}
	for k, v := range po {
		if v == nil {
			delete(do, k)
		} else {
			do[k] = merge(do[k], v)
		}
	}

	return do
}

func decode(b []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()

	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNotJSON, err)
	}
	if _, err := dec.Token(); err == nil {
		return nil, fmt.Errorf("%w: data after the value", ErrNotJSON)
	}

	return v, nil
}
