package fuzz

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage/memory"
)

// pipelineWith wires the pipeline with explicit config.
func pipelineWith(t *testing.T, cfg scheduling.Config) *pipeline {
	t.Helper()
	pub := newPublisher()
	b := bridge.New(pub)
	store := memory.New()
	cfg.Store, cfg.Deliver = store, b.Deliver
	svc, err := scheduling.New(cfg)
	if err != nil {
		t.Fatalf("scheduling.New: %v", err)
	}
	b.Register(svc)
	ctx, cancel := context.WithCancel(context.Background())
	if err := svc.Start(ctx); err != nil {
		cancel()
		t.Fatalf("svc.Start: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = svc.Stop(stopCtx)
	})
	return &pipeline{t: t, b: b, pub: pub, store: store, svc: svc}
}

// TestBodyUntouched pins the data rule: the body of every
// action except patch is opaque — hydra stores and republishes
// it byte for byte without reading it, whatever its format. A
// patch is the exception: its body must be JSON (RFC 7386),
// and it only applies onto stored JSON data.
func TestBodyUntouched(t *testing.T) {
	// A protobuf-ish body with NULs and non-UTF8 bytes, straight
	// from the definition to the occurrences.
	binary := []byte{0x0a, 0x05, 's', 'u', 'b', '-', '9', 0x00, 0xff, 0x10, 0xc6, 0x0f}
	p := newPipeline(t)
	m := def("opaque.data", 1, map[string]string{"id": "opaque-1", "type": "interval", "rule": "PT0.05S"}, binary)
	m.Header["content-type"] = []string{"application/x-protobuf"}
	m.Time = time.Now()
	if r := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second); !acked(r) {
		t.Fatalf("binary body rejected: %+v", r)
	}
	waitFor(t, 10*time.Second, func() bool { return p.pub.count() > 0 }, "occurrence never published")
	for _, occ := range p.pub.snapshot() {
		if string(occ.Data) != string(binary) {
			t.Fatalf("binary data mutated in transit: %q", occ.Data)
		}
	}

	// A put of arbitrary bytes: also untouched, and occurrences
	// published after it carry those bytes.
	p2 := newPipeline(t)
	m = def("opaque.data", 1, map[string]string{"id": "opaque-2", "type": "interval", "rule": "PT0.05S"}, binary)
	m.Time = time.Now()
	if r := handleSafely(t, p2.b, []bridge.Message{m}, 5*time.Second); !acked(r) {
		t.Fatalf("base rejected: %+v", r)
	}
	weird := "\x00\xff\xfe not utf8 \x00"
	m = def("opaque.data", 2, map[string]string{"id": "opaque-2", "action": "put"}, []byte(weird))
	m.Time = time.Now()
	if r := handleSafely(t, p2.b, []bridge.Message{m}, 5*time.Second); !acked(r) {
		t.Fatalf("put of binary body rejected: %+v", r)
	}
	waitFor(t, 10*time.Second, func() bool {
		for _, occ := range p2.pub.snapshot() {
			if string(occ.Data) == weird {
				return true
			}
		}
		return false
	}, "occurrence with the put's bytes never published")
	for _, occ := range p2.pub.snapshot() {
		if string(occ.Data) != weird && string(occ.Data) != string(binary) {
			t.Fatalf("data mutated in transit: %q", occ.Data)
		}
	}

	// patch is the exception: its body must be JSON.
	m = def("opaque.data", 3, map[string]string{"id": "opaque-2", "action": "patch"}, []byte("not json"))
	m.Time = time.Now()
	if r := handleSafely(t, p2.b, []bridge.Message{m}, 5*time.Second); !anyDiscarded(r) {
		t.Fatalf("patch with a non-JSON body accepted: %+v", r)
	}
	// ...and it only applies onto stored JSON data: the stored
	// body is not JSON, so a JSON patch is discarded too.
	m = def("opaque.data", 4, map[string]string{"id": "opaque-2", "action": "patch"}, []byte(`{"a":1}`))
	m.Time = time.Now()
	if r := handleSafely(t, p2.b, []bridge.Message{m}, 5*time.Second); !anyDiscarded(r) {
		t.Fatalf("patch over non-JSON data accepted: %+v", r)
	}
}

// TestPatchBodyMustBeJSON pins the patch's own rule: a JSON
// Merge Patch is JSON, and a patch whose body is not JSON is
// discarded before it ever reaches the store. A null patch
// replaces the document whole, as RFC 7386 defines.
func TestPatchBodyMustBeJSON(t *testing.T) {
	p := newPipeline(t)
	base := def("patch.json", 1, map[string]string{"id": "p-1", "type": "once", "rule": "PT10M"}, []byte(`{"v":1}`))
	base.Time = time.Now()
	if r := handleSafely(t, p.b, []bridge.Message{base}, 5*time.Second); !acked(r) {
		t.Fatalf("base rejected: %+v", r)
	}
	for i, bad := range []string{"", "not json", "\x08\x96", "{", `[1,2`, "  "} {
		m := def("patch.json", int64(2+i), map[string]string{"id": "p-1", "action": "patch"}, []byte(bad))
		m.Time = time.Now()
		if r := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second); !anyDiscarded(r) {
			t.Fatalf("patch body %q accepted", bad)
		}
	}
	// RFC 7386: a null patch (or any non-object JSON) replaces
	// the document whole.
	for i, whole := range []string{`null`, `"text"`, `42`, `[]`} {
		m := def("patch.json", int64(10+i), map[string]string{"id": "p-1", "action": "patch"}, []byte(whole))
		m.Time = time.Now()
		if r := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second); !acked(r) {
			t.Fatalf("patch body %q rejected: %+v", whole, r)
		}
	}
}

// TestMaxDataBound pins the size guard: a body over MAX_DATA is
// discarded before anything is stored (the broker would reject
// its occurrence on publish, a poison schedule), and a body
// exactly at the limit passes. The limit is configurable per
// bridge; the default is 1 MiB, the NATS max_payload default.
func TestMaxDataBound(t *testing.T) {
	const mib = bridge.DefaultMaxData

	// The default: 1 MiB passes, one byte more is discarded.
	p := newPipeline(t)
	m := def("size.limit", 1, map[string]string{"id": "size-ok", "type": "interval", "rule": "PT10M"}, make([]byte, mib))
	m.Time = time.Now()
	if r := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second); !acked(r) {
		t.Fatalf("body of exactly %d bytes rejected: %+v", mib, r)
	}
	m = def("size.limit", 2, map[string]string{"id": "size-big", "type": "interval", "rule": "PT10M"}, make([]byte, mib+1))
	m.Time = time.Now()
	r := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second)
	if !anyDiscarded(r) {
		t.Fatalf("body of %d bytes accepted", mib+1)
	}
	if !strings.Contains(r[0].Err.Error(), "MAX_DATA") {
		t.Fatalf("error must name the limit: %v", r[0].Err)
	}
	if _, err := p.store.LoadSchedule(context.Background(), "size.limit|size-big"); err == nil {
		t.Fatal("oversized body stored")
	}
	if _, err := p.store.LoadSchedule(context.Background(), "size.limit|size-ok"); err != nil {
		t.Fatalf("at-limit body not stored: %v", err)
	}

	// A stricter bridge bound is honoured too.
	p2 := pipelineWithBridge(t, 64)
	m = def("size.limit", 1, map[string]string{"id": "small-ok", "type": "interval", "rule": "PT10M"}, make([]byte, 64))
	m.Time = time.Now()
	if r := handleSafely(t, p2.b, []bridge.Message{m}, 5*time.Second); !acked(r) {
		t.Fatalf("body of exactly 64 bytes rejected: %+v", r)
	}
	m = def("size.limit", 2, map[string]string{"id": "small-big", "type": "interval", "rule": "PT10M"}, make([]byte, 65))
	m.Time = time.Now()
	if r := handleSafely(t, p2.b, []bridge.Message{m}, 5*time.Second); !anyDiscarded(r) {
		t.Fatalf("body of 65 bytes accepted with a 64-byte limit")
	}
}

// pipelineWithBridge wires the pipeline with a custom MAX_DATA.
func pipelineWithBridge(t *testing.T, maxData int) *pipeline {
	t.Helper()
	pub := newPublisher()
	b := bridge.New(pub, bridge.WithMaxData(maxData))
	store := memory.New()
	svc, err := scheduling.New(scheduling.Config{Store: store, Deliver: b.Deliver})
	if err != nil {
		t.Fatalf("scheduling.New: %v", err)
	}
	b.Register(svc)
	ctx, cancel := context.WithCancel(context.Background())
	if err := svc.Start(ctx); err != nil {
		cancel()
		t.Fatalf("svc.Start: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = svc.Stop(stopCtx)
	})
	return &pipeline{t: t, b: b, pub: pub, store: store, svc: svc}
}

// TestHistoryRevisionsCap pins the retention policy: with a cap
// of 3, older archives are deleted as new revisions are made,
// the current schedule and its newest 3 archives remain, and a
// rollback to a purged revision fails cleanly.
func TestHistoryRevisionsCap(t *testing.T) {
	p := pipelineWith(t, scheduling.Config{HistoryRevisions: 3})
	const key = "retention.test|cap-1"

	// Create + 5 puts with distinct data: revisions 1..6.
	m := def("retention.test", 1, map[string]string{
		"id": "cap-1", "type": "once", "rule": "PT10M",
	}, []byte(`{"v":1}`))
	m.Time = time.Now()
	if r := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second); !acked(r) {
		t.Fatalf("create rejected: %+v", r)
	}
	for v := 2; v <= 6; v++ {
		m := def("retention.test", int64(v), map[string]string{"id": "cap-1", "action": "put"}, []byte(fmt.Sprintf(`{"v":%d}`, v)))
		m.Time = time.Now()
		if r := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second); !acked(r) {
			t.Fatalf("put v%d rejected: %+v", v, r)
		}
	}

	// Revisions 3, 4, 5 are archived (the last 3) and the
	// current is 6, never archived until the next change.
	for _, rev := range []int{3, 4, 5} {
		sch, err := p.store.LoadSchedule(context.Background(), fmt.Sprintf("%s#%d", key, rev))
		if err != nil {
			t.Fatalf("archive %d: %v", rev, err)
		}
		if want := fmt.Sprintf(`{"v":%d}`, rev); string(sch.Data) != want {
			t.Fatalf("archive %d data %s, want %s", rev, sch.Data, want)
		}
	}
	// 1 and 2 are purged.
	for _, rev := range []int{1, 2} {
		if _, err := p.store.LoadSchedule(context.Background(), fmt.Sprintf("%s#%d", key, rev)); err == nil {
			t.Fatalf("archive %d still stored beyond the cap", rev)
		}
	}
	// The live schedule carries the last data.
	sch, err := p.store.LoadSchedule(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if string(sch.Data) != `{"v":6}` {
		t.Fatalf("current data %s", sch.Data)
	}

	// Rollback to a purged revision fails cleanly; to a kept
	// one restores its data.
	for _, attempt := range []struct {
		to     int
		wantOK bool
		data   string
	}{{1, false, ""}, {2, false, ""}, {3, true, `{"v":3}`}, {4, true, `{"v":4}`}} {
		rec := map[string]string{
			"id": "cap-1", "action": "rollback", "revision": fmt.Sprint(attempt.to),
		}
		m := def("retention.test", int64(10+attempt.to), rec, nil)
		m.Time = time.Now()
		r := handleSafely(t, p.b, []bridge.Message{m}, 5*time.Second)
		if attempt.wantOK != acked(r) {
			t.Fatalf("rollback to %d: %+v, want acked=%v", attempt.to, r, attempt.wantOK)
		}
		if attempt.wantOK {
			cur, err := p.store.LoadSchedule(context.Background(), key)
			if err != nil {
				t.Fatal(err)
			}
			if string(cur.Data) != attempt.data {
				t.Fatalf("rollback to %d left data %s", attempt.to, cur.Data)
			}
		} else if !errors.Is(r[0].Err, contract.ErrInvalid) {
			t.Fatalf("rollback to purged revision %d: err %v, want an invalid-definition error", attempt.to, r[0].Err)
		}
	}
}
