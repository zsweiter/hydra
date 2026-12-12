package natsbroker

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage/memory"
)

// orderHandler keys messages by their "k" header, reports those
// with a "barrier" header as barriers, and records the keys in
// the order it processed them. A key in hold takes that long; a
// key in fail is always retried.
type orderHandler struct {
	mu    sync.Mutex
	order []string
	hold  map[string]time.Duration
	fail  map[string]bool
}

func (h *orderHandler) Key(m bridge.Message) string { return m.Header.Get("k") }

func (h *orderHandler) Barrier(m bridge.Message) bool { return m.Header.Get("barrier") != "" }

func (h *orderHandler) Handle(ctx context.Context, msgs []bridge.Message) []bridge.Result {
	results := make([]bridge.Result, len(msgs))
	for i, m := range msgs {
		k := m.Header.Get("k")
		if d := h.hold[k]; d > 0 {
			time.Sleep(d)
		}
		if h.fail[k] {
			results[i] = bridge.Result{Outcome: bridge.Retry, Err: fmt.Errorf("%s fails", k)}
			continue
		}
		h.mu.Lock()
		h.order = append(h.order, k)
		h.mu.Unlock()
	}
	return results
}

func (h *orderHandler) processed() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.order)
}

// waitFor waits until every key in keys was processed.
func (h *orderHandler) waitFor(t *testing.T, within time.Duration, keys ...string) []string {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		got := h.processed()
		if !slices.ContainsFunc(keys, func(k string) bool { return !slices.Contains(got, k) }) {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("processed %v after %s, want %v", got, within, keys)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// slotOf is the slot Consume gives key among n.
func slotOf(key string, n int) uint32 {
	f := fnv.New32a()
	f.Write([]byte(key))
	return f.Sum32() % uint32(n)
}

// apart fails unless keys go to different slots among n, so a
// test shows what runs in parallel.
func apart(t *testing.T, n int, keys ...string) {
	t.Helper()
	seen := map[uint32]string{}
	for _, k := range keys {
		s := slotOf(k, n)
		if other, ok := seen[s]; ok {
			t.Fatalf("%s and %s share slot %d of %d", k, other, s, n)
		}
		seen[s] = k
	}
}

func publishKey(t *testing.T, js jetstream.JetStream, subject, key string, barrier bool) {
	t.Helper()
	m := nats.NewMsg(subject)
	m.Header.Set("k", key)
	if barrier {
		m.Header.Set("barrier", "1")
	}
	if _, err := js.PublishMsg(context.Background(), m); err != nil {
		t.Fatal(err)
	}
}

func consume(t *testing.T, js jetstream.JetStream, cfg Config, h Handler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := Consume(ctx, js, cfg, h); !errors.Is(err, context.Canceled) {
			t.Errorf("Consume returned %v", err)
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	for _, name := range cfg.Streams {
		waitForConsumer(t, js, name, cfg.Consumer)
	}
}

// A barrier waits for the messages published before it, of
// other keys processed in parallel, then applies; one published
// after it is not waited for.
func TestBarrier_WaitsForEarlierMessages(t *testing.T) {
	js, streams := testJetStream(t, 1)
	s := streams[0]
	apart(t, 8, "member", "group", "later")
	h := &orderHandler{hold: map[string]time.Duration{"member": 300 * time.Millisecond}}
	health := &Health{}
	consume(t, js, Config{Streams: defStreams(streams), Workers: 8, Health: health}, h)

	subject := contract.DefinitionSubject(s.subject("a"))
	publishKey(t, js, subject, "member", false)
	publishKey(t, js, subject, "group", true)
	publishKey(t, js, subject, "later", false)

	got := h.waitFor(t, 5*time.Second, "member", "group", "later")
	if slices.Index(got, "group") < slices.Index(got, "member") {
		t.Fatalf("processed %v: the group before the member published earlier", got)
	}
	if slices.Index(got, "later") > slices.Index(got, "group") {
		t.Fatalf("processed %v: what was published after the barrier waited for it", got)
	}
	if health.BarrierWaits() == 0 || health.BarrierTimeouts() != 0 {
		t.Fatalf("%d waits and %d timeouts, want some waits and no timeout", health.BarrierWaits(), health.BarrierTimeouts())
	}
}

// Messages outside the consumer's filters, interleaved in the
// stream, do not hold a barrier: the ack floor skips them. On a
// work-queue stream too.
func TestBarrier_SkipsFilteredOut(t *testing.T) {
	for _, retention := range []jetstream.RetentionPolicy{jetstream.LimitsPolicy, jetstream.WorkQueuePolicy} {
		t.Run(retention.String(), func(t *testing.T) {
			js, _ := testJetStream(t, 0)
			name := fmt.Sprintf("HYDRA_TEST_FILTER_%d", time.Now().UnixNano())
			createStream(t, js, name, name+".>", retention)
			health := &Health{}
			h := &orderHandler{}
			consume(t, js, Config{Streams: []string{name}, Subjects: []string{name + ".in.>"}, Workers: 8, Health: health, BarrierTimeout: 5 * time.Second}, h)

			for i := range 5 {
				publishKey(t, js, fmt.Sprintf("%s.out.%d", name, i), "out", false)
				publishKey(t, js, fmt.Sprintf("%s.in.%d", name, i), fmt.Sprintf("m%d", i), false)
			}
			publishKey(t, js, name+".out.x", "out", false)
			start := time.Now()
			publishKey(t, js, name+".in.g", "group", true)

			got := h.waitFor(t, 3*time.Second, "group")
			if took := time.Since(start); took > 2*time.Second || health.BarrierTimeouts() != 0 {
				t.Fatalf("the barrier applied after %s with %d timeouts", took, health.BarrierTimeouts())
			}
			if slices.Contains(got, "out") {
				t.Fatalf("processed %v: a message outside the filters", got)
			}
			if len(got) != 6 || got[5] != "group" {
				t.Fatalf("processed %v, want the 5 members, then the group", got)
			}
		})
	}
}

// Barriers of one group apply in the order published, after
// what came before them.
func TestBarrier_InOrder(t *testing.T) {
	js, streams := testJetStream(t, 1)
	s := streams[0]
	h := &orderHandler{hold: map[string]time.Duration{"member": 200 * time.Millisecond}}
	consume(t, js, Config{Streams: defStreams(streams), Workers: 8}, h)

	subject := contract.DefinitionSubject(s.subject("a"))
	publishKey(t, js, subject, "member", false)
	for i := range 5 {
		publishKey(t, js, subject, fmt.Sprintf("change-%d", i), true)
	}

	got := h.waitFor(t, 5*time.Second, "member", "change-0", "change-1", "change-2", "change-3", "change-4")
	want := []string{"member", "change-0", "change-1", "change-2", "change-3", "change-4"}
	if !slices.Equal(got, want) {
		t.Fatalf("processed %v, want %v", got, want)
	}
}

// A message published earlier that keeps failing holds a
// barrier only up to BarrierTimeout.
func TestBarrier_Timeout(t *testing.T) {
	js, streams := testJetStream(t, 1)
	s := streams[0]
	h := &orderHandler{fail: map[string]bool{"stuck": true}}
	health := &Health{}
	consume(t, js, Config{
		Streams: defStreams(streams), Workers: 8, Health: health,
		RetryDelay: 100 * time.Millisecond, BarrierTimeout: 600 * time.Millisecond,
	}, h)

	subject := contract.DefinitionSubject(s.subject("a"))
	publishKey(t, js, subject, "stuck", false)
	start := time.Now()
	publishKey(t, js, subject, "group", true)

	h.waitFor(t, 5*time.Second, "group")
	if took := time.Since(start); took < 600*time.Millisecond {
		t.Fatalf("the barrier applied after %s, before the timeout", took)
	}
	if n := health.BarrierTimeouts(); n != 1 {
		t.Fatalf("%d timeouts, want 1", n)
	}
}

// Instances sharing the durable consumer: a barrier one of them
// takes waits for the message another one is processing.
func TestBarrier_AcrossInstances(t *testing.T) {
	js, streams := testJetStream(t, 1)
	s := streams[0]
	h := &orderHandler{hold: map[string]time.Duration{}}
	for i := range 20 {
		h.hold[fmt.Sprintf("member-%d", i)] = 100 * time.Millisecond
	}
	cfg := Config{Streams: defStreams(streams), Workers: 8}
	consume(t, js, cfg, h)
	consume(t, js, cfg, h)

	subject := contract.DefinitionSubject(s.subject("a"))
	for i := range 20 {
		publishKey(t, js, subject, fmt.Sprintf("member-%d", i), false)
	}
	publishKey(t, js, subject, "group", true)

	keys := []string{"group"}
	for i := range 20 {
		keys = append(keys, fmt.Sprintf("member-%d", i))
	}
	got := h.waitFor(t, 10*time.Second, keys...)
	if got[len(got)-1] != "group" {
		t.Fatalf("processed %v: the group before members published earlier", got)
	}
}

// With the bridge: members created and their group paused right
// after, in a burst, never fire.
func TestBarrier_PausedGroupBurst(t *testing.T) {
	js, streams := testJetStream(t, 1)
	s := streams[0]
	b := bridge.New(NewPublisher(js))
	svc, err := scheduling.New(scheduling.Config{Store: memory.New(), Deliver: b.Deliver})
	if err != nil {
		t.Fatal(err)
	}
	b.Register(svc)
	ctx, cancel := context.WithCancel(context.Background())
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if err := svc.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	consume(t, js, Config{Streams: defStreams(streams), Workers: 16}, b)
	got := occurrences(t, js, s, s.subject("a"))

	// Published at once, so members and changes are processed
	// together, in parallel.
	const groups, members = 50, 20
	var defs []contract.Definition
	for g := range groups {
		group := fmt.Sprintf("g%d", g)
		for m := range members {
			defs = append(defs, contract.Definition{
				ID: fmt.Sprintf("%s-%d", group, m), Type: contract.TypeOnce, Rule: "PT1S", Group: group,
			})
		}
		defs = append(defs, contract.Definition{Action: contract.ActionPause, Group: group})
	}
	// A schedule outside the groups shows occurrences flow.
	defs = append(defs, contract.Definition{ID: "control", Type: contract.TypeOnce, Rule: "PT1S"})
	for i, d := range defs {
		headers, err := contract.Headers(contract.NATS, contract.Event{
			ID: fmt.Sprintf("evt-%d", i), Source: "/tests", Type: "com.acme.reminder",
		}, d)
		if err != nil {
			t.Fatal(err)
		}
		m := nats.NewMsg(contract.DefinitionSubject(s.subject("a")))
		for k, v := range headers {
			m.Header.Set(k, v)
		}
		if _, err := js.PublishMsgAsync(m); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-js.PublishAsyncComplete():
	case <-time.After(5 * time.Second):
		t.Fatal("publishing did not complete")
	}

	timeout := time.After(3 * time.Second)
	sawControl := false
	for {
		select {
		case m := <-got:
			id := m.Headers().Get("ce-hydraschedule")
			if id != "control" {
				t.Fatalf("%s fired, its group paused right after it was published", id)
			}
			sawControl = true
		case <-timeout:
			if !sawControl {
				t.Fatal("the control schedule did not fire")
			}
			return
		}
	}
}
