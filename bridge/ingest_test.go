package bridge

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/zsweiter/hydra/domain"
)

// Every result reports what its message did.
func TestResultEffects(t *testing.T) {
	h := newHarness(t)
	const sub = "reminders"
	put := msg(sub, 9, map[string]string{"id": "a", "action": "put"}, "other")

	cases := []struct {
		name string
		msg  Message
		want Effect
		rev  int
	}{
		{"create", define(sub, "a", "g", 1), EffectRegistered, 1},
		{"same again", define(sub, "a", "g", 2), EffectUnchanged, 0},
		{"older", define(sub, "a", "g", 1), EffectStale, 0},
		{"replace", msg(sub, 3, map[string]string{"id": "a", "action": "replace", "type": "interval", "rule": "PT2H", "group": "g"}, "body-a"), EffectRegistered, 2},
		{"pause", oneChange(sub, "a", "pause", 4), EffectPaused, 0},
		{"pause again", oneChange(sub, "a", "pause", 5), EffectUnchanged, 0},
		{"resume", oneChange(sub, "a", "resume", 6), EffectResumed, 0},
		{"put", put, EffectDataChanged, 3},
		{"group", groupChange(sub, "g", "pause", 10), EffectGroupChanged, 0},
		{"cancel", oneChange(sub, "a", "cancel", 11), EffectCancelled, 0},
		{"delete", oneChange(sub, "a", "delete", 12), EffectDeleted, 0},
		{"no recurrence", Message{Subject: "schedule.reminders", Header: Header{"ce-id": {"x"}}}, EffectIgnored, 0},
	}
	for _, c := range cases {
		r := h.handle(t, c.msg)[0]
		if r.Outcome != Ack || r.Effect != c.want || r.Revision != c.rev {
			t.Fatalf("%s: %v %q revision %d (%v), want %q revision %d", c.name, r.Outcome, r.Effect, r.Revision, r.Err, c.want, c.rev)
		}
	}

	h.ok(t, define(sub, "b1", "g2", 20), define(sub, "b2", "g2", 21))
	if r := h.handle(t, groupChange(sub, "g2", "pause", 22))[0]; r.Changed != 2 {
		t.Fatalf("group pause changed %d, want 2", r.Changed)
	}
}

// Ingest stamps versions in submission order, so the last
// change submitted of a schedule wins, and reports each
// message's result in order.
func TestIngest(t *testing.T) {
	h := newHarness(t)
	in := NewIngest(h.b, IngestConfig{Workers: 4, Batch: 8})
	defer in.Close()
	ctx := context.Background()

	def := func(id string) Message {
		m := define("reminders", id, "", 0)
		m.Version = 0
		return m
	}
	change := func(id, action string) Message {
		m := oneChange("reminders", id, action, 0)
		m.Version = 0
		return m
	}

	res, err := in.Submit(ctx, []Message{def("a"), def("b"), change("a", "pause"), change("b", "cancel")})
	if err != nil {
		t.Fatal(err)
	}
	want := []Effect{EffectRegistered, EffectRegistered, EffectPaused, EffectCancelled}
	for i, r := range res {
		if r.Outcome != Ack || r.Effect != want[i] {
			t.Fatalf("result %d = %v %q (%v), want %q", i, r.Outcome, r.Effect, r.Err, want[i])
		}
	}
	if h.status(t, "reminders", "a") != domain.SchedulePaused || h.status(t, "reminders", "b") != domain.ScheduleCancelled {
		t.Fatal("changes not applied in order")
	}

	// Concurrent callers on many schedules: every one saved,
	// and per schedule the last submitted wins.
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for c := range 16 {
		wg.Go(func() {
			for i := range 8 {
				id := fmt.Sprintf("c%d-%d", c, i)
				res, err := in.Submit(ctx, []Message{def(id), change(id, "pause"), change(id, "resume"), change(id, "pause")})
				if err != nil {
					errs <- err
					return
				}
				for _, r := range res {
					if r.Outcome != Ack {
						errs <- fmt.Errorf("%s: %v %v", id, r.Outcome, r.Err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for c := range 16 {
		for i := range 8 {
			if got := h.status(t, "reminders", fmt.Sprintf("c%d-%d", c, i)); got != domain.SchedulePaused {
				t.Fatalf("c%d-%d = %v, want paused", c, i, got)
			}
		}
	}

	// Versions only grow, even within one clock tick.
	if a, b := in.nextVersion(5), in.nextVersion(5); b <= a {
		t.Fatalf("versions %d then %d", a, b)
	}
}

func TestIngestClosed(t *testing.T) {
	h := newHarness(t)
	in := NewIngest(h.b, IngestConfig{})
	in.Close()
	in.Close()
	if _, err := in.Submit(context.Background(), []Message{define("r", "a", "", 1)}); !errors.Is(err, ErrIngestClosed) {
		t.Fatalf("Submit after Close = %v", err)
	}
}

func TestIngestCancelled(t *testing.T) {
	h := newHarness(t)
	in := NewIngest(h.b, IngestConfig{})
	defer in.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := in.Submit(ctx, []Message{define("r", "a", "", 1)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Submit with a cancelled context = %v", err)
	}
}
