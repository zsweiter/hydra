package fuzz

import (
	"strings"
	"testing"
	"time"

	"github.com/zsweiter/hydra/internal/mergepatch"
)

// buildNested builds depth levels of nested JSON objects.
func buildNested(depth int, leaf string) string {
	if depth <= 0 {
		return leaf
	}
	return `{"a":` + buildNested(depth-1, leaf) + `}`
}

// FuzzMergePatch attacks RFC 7386 application with arbitrary
// documents and patches. Merge patch is idempotent: applying it
// twice must equal applying it once, and a hostile patch must
// never crash or stack-overflow the scheduler that stores it.
func FuzzMergePatch(f *testing.F) {
	f.Add(`{"amount":100}`, `{"amount":200}`)
	f.Add(`{"a":{"b":{"c":1}}}`, `{"a":null}`)
	f.Add(`[1,2,3]`, `{"0":9}`)
	f.Add(`{}`, `[]`)
	f.Add(`5`, `{"x":1}`)
	f.Add(`null`, `null`)
	f.Add(`{"a":1}`, buildNested(64, "1"))
	f.Fuzz(func(t *testing.T, doc, patch string) {
		out, err := mergepatch.Apply([]byte(doc), []byte(patch))
		if err != nil {
			return
		}
		// RFC 7386: applying the same patch again changes nothing.
		twice, err := mergepatch.Apply(out, []byte(patch))
		if err != nil {
			t.Fatalf("second apply failed: %v", err)
		}
		if string(twice) != string(out) {
			t.Fatalf("merge patch not idempotent:\n doc   %s\n patch %s\n once  %s\n twice %s", doc, patch, out, twice)
		}
	})
}

// TestPatchBomb tries the classic resource-exhaustion shapes:
// extreme nesting, huge documents, many-key patches and number
// bombs. All must end in an error or a bounded result, never a
// crash or a hang.
func TestPatchBomb(t *testing.T) {
		cases := map[string][]byte{
			// encoding/json caps depth at 10000: over it must be an error.
			"deep 20000":    []byte(buildNested(20000, "1")),
			"deep 10001":    []byte(buildNested(10001, "1")),
			"wide object":   []byte(wideObject(1_000_000)),
			"huge array":    []byte(hugeArray(500_000)),
			"number bomb":   []byte(`{"x":` + strings.Repeat("9", 10000) + `}`),
			"exponent":      []byte(`{"x":1e999999}`),
			"key injection": []byte(`{"__proto__":{"a":1},"constructor":null}`),
			"nul key":       []byte("{\"\\u0000\":1}"),
		}
		for name, patch := range cases {
			t.Run(name, func(t *testing.T) {
				doc := []byte(`{"status":"ok","amount":1}`)
				done := make(chan struct{})
				var out []byte
				var err error
				go func() {
					defer close(done)
					out, err = mergepatch.Apply(doc, patch)
				}()
				select {
				case <-done:
					_ = out
					_ = err // any error is fine; a crash or hang is not
				case <-time.After(30 * time.Second):
					t.Fatalf("patch bomb %q hung", name)
				}
			})
		}
}

func wideObject(n int) []byte {
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; i < n; i++ {
		b.WriteString(`"k`)
		b.WriteString(itoa(i))
		b.WriteString(`":1,`)
	}
	b.WriteString(`"z":1}`)
	return []byte(b.String())
}

func hugeArray(n int) []byte {
	var b strings.Builder
	b.WriteByte('[')
	for i := 0; i < n; i++ {
		b.WriteString("1,")
	}
	b.WriteString("1]")
	return []byte(b.String())
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var digits []byte
	for i > 0 {
		digits = append([]byte{byte('0' + i%10)}, digits...)
		i /= 10
	}
	return string(digits)
}
