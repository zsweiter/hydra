package natsbroker

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage/memory"
)

// TestConsumeLeavesNoGoroutines runs a full Consume against a
// live JetStream, publishes a definition, waits for it to fire,
// cancels, and requires the goroutine count to come back to
// what it was: workers, slots, the barrier, the supervisers —
// everything. A goroutine stuck here keeps a message's memory
// alive for the life of the process.
func TestConsumeLeavesNoGoroutines(t *testing.T) {
	baseline := runtime.NumGoroutine()
	// Registered before testJetStream's cleanup, so it runs
	// last: the NATS connection and its client goroutines are
	// closed by then.
	t.Cleanup(func() {
		check := time.Now().Add(5 * time.Second)
		for {
			runtime.GC()
			if n := runtime.NumGoroutine(); n <= baseline {
				return
			} else if time.Now().After(check) {
				var out bytes.Buffer
				_ = pprof.Lookup("goroutine").WriteTo(&out, 2)
				t.Errorf("goroutines did not return to %d (now %d):\n%s", baseline, runtime.NumGoroutine(), out.String())
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	js, streams := testJetStream(t, 1)
	health := &Health{}
	ctx, cancel := context.WithCancel(context.Background())

	b := bridge.New(NewPublisher(js))
	svc, err := scheduling.New(scheduling.Config{Store: memory.New(), Deliver: b.Deliver})
	if err != nil {
		t.Fatal(err)
	}
	b.Register(svc)
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	const consumer = "leak-test"
	done := make(chan error, 1)
	go func() {
		done <- Consume(ctx, js, Config{Streams: defStreams(streams), Consumer: consumer, Workers: 4, IdleTimeout: 200 * time.Millisecond, Health: health}, b)
	}()

	// Wait for the consumer to exist: a new one delivers from
	// "new", so a definition published before it attaches is
	// never delivered.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := js.Consumer(ctx, streams[0].defs, consumer); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the consumer never attached")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// A definition due at once: it is consumed, delivered and
	// claimed, so the whole pipeline ran at least once.
	got := occurrences(t, js, streams[0], streams[0].subject("leak"))
	publish(t, js, streams[0].subject("leak"), contract.Definition{ID: "x", Type: contract.TypeOnce, Rule: "PT0.05S"}, nil)
	expect(t, got, "the pipeline ran")

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Consume: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Consume did not return after cancel")
	}
}
