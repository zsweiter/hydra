package fuzz

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage/memory"
)

// fakePublisher records everything the bridge publishes, so
// tests can inspect occurrences for leaks, loops and tampering.
// fail makes publishing fail per subject, to model a broker
// rejecting a hostile message.
type fakePublisher struct {
	mu       sync.Mutex
	msgs     []bridge.Message
	attempts int
	fail     map[string]error // subject -> publish error
}

func newPublisher() *fakePublisher { return &fakePublisher{fail: map[string]error{}} }

func (p *fakePublisher) Publish(_ context.Context, msg bridge.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.attempts++
	if err, ok := p.fail[msg.Subject]; ok {
		return err
	}
	p.msgs = append(p.msgs, msg)
	return nil
}

func (p *fakePublisher) snapshot() []bridge.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]bridge.Message(nil), p.msgs...)
}

func (p *fakePublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.msgs)
}

func (p *fakePublisher) attemptCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.attempts
}

// pipeline wires bridge + scheduler + memory store, as a real
// deployment does, so adversarial tests exercise the full path
// from definition to published occurrence.
type pipeline struct {
	t     *testing.T
	b     *bridge.Bridge
	pub   *fakePublisher
	store *memory.Storage
	svc   *scheduling.Service
}

func newPipeline(t *testing.T) *pipeline {
	t.Helper()
	pub := newPublisher()
	b := bridge.New(pub)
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

// version counters per schedule id, as a broker would assign.
type versions struct {
	mu sync.Mutex
	n  map[string]int64
}

func newVersions() *versions { return &versions{n: map[string]int64{}} }

func (v *versions) next(id string) int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.n[id]++
	return v.n[id]
}

// def builds a definition event for occurrences on subject (the
// message is published under the definitions prefix). rec maps
// recurrence attribute names without the "recurrence" prefix.
func def(subject string, version int64, rec map[string]string, data []byte) bridge.Message {
	h := bridge.Header{
		"ce-specversion": {"1.0"},
		"ce-id":          {fmt.Sprintf("evt-%d", version)},
		"ce-source":      {"/tests/fuzz"},
		"ce-type":        {"com.fuzz.adversarial"},
		"content-type":   {"application/octet-stream"},
	}
	for k, v := range rec {
		h["ce-recurrence"+k] = []string{v}
	}
	return bridge.Message{
		Subject: contract.DefinitionSubject(subject),
		Header:  h,
		Data:    data,
		ID:      fmt.Sprintf("stream:%d", version),
		Version: version,
	}
}

// handleSafely runs Handle under a watchdog: any input that
// hangs the pipeline is a critical bug (a producer can redeliver
// it forever).
func handleSafely(t *testing.T, b *bridge.Bridge, msgs []bridge.Message, budget time.Duration) []bridge.Result {
	t.Helper()
	done := make(chan []bridge.Result, 1)
	go func() { defer close(done); done <- b.Handle(context.Background(), msgs) }()
	select {
	case r := <-done:
		return r
	case <-time.After(budget):
		t.Fatalf("Handle hung for %v on %d message(s)", budget, len(msgs))
		return nil
	}
}

// acked reports whether every result was acknowledged.
func acked(results []bridge.Result) bool {
	for _, r := range results {
		if r.Outcome != bridge.Ack {
			return false
		}
	}
	return true
}

// anyDiscarded reports whether at least one result was a
// discard (invalid definition, contract violation).
func anyDiscarded(results []bridge.Result) bool {
	for _, r := range results {
		if r.Outcome == bridge.Discard {
			return true
		}
	}
	return false
}

// waitFor polls cond until it holds or the timeout expires.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s (after %v)", msg, timeout)
}

// occurrencesUnderPrefix finds published messages whose subject
// sits under the definitions prefix: occurrences there would be
// consumed as definitions, so they can loop or shadow schedules.
func occurrencesUnderPrefix(published []bridge.Message) []bridge.Message {
	var bad []bridge.Message
	for _, m := range published {
		if strings.HasPrefix(m.Subject, contract.DefinitionPrefix) {
			bad = append(bad, m)
		}
	}
	return bad
}
