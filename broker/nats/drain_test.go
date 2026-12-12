package natsbroker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
)

// holdHandler takes hold to process a batch, or until its ctx
// ends, and reports the context's error.
type holdHandler struct {
	hold    time.Duration
	started chan struct{}
	ctxErr  chan error
}

func (h *holdHandler) Key(m bridge.Message) string { return m.Subject }

func (h *holdHandler) Handle(ctx context.Context, msgs []bridge.Message) []bridge.Result {
	h.started <- struct{}{}
	select {
	case <-time.After(h.hold):
	case <-ctx.Done():
	}
	h.ctxErr <- ctx.Err()

	results := make([]bridge.Result, len(msgs))
	if ctx.Err() != nil {
		for i := range results {
			results[i] = bridge.Result{Outcome: bridge.Retry, Err: ctx.Err()}
		}
	}
	return results
}

// consumeOne starts Consume on the definitions stream of s,
// publishes one message and stops Consume once h holds it. It
// returns how long Consume took to return after the stop and
// h's context error.
func consumeOne(t *testing.T, js jetstream.JetStream, s testStream, h *holdHandler, drain time.Duration) (time.Duration, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Consume(ctx, js, Config{Streams: []string{s.defs}, DrainTimeout: drain}, h)
	}()
	waitForConsumer(t, js, s.defs, "")

	if _, err := js.Publish(context.Background(), contract.DefinitionSubject(s.subject("a")), []byte("x")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.started:
	case <-time.After(5 * time.Second):
		t.Fatal("message not handled")
	}

	cancel()
	stopped := time.Now()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Consume returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Consume did not return")
	}
	ctxErr := <-h.ctxErr
	return time.Since(stopped), ctxErr
}

func TestConsume_DrainFinishesMessagesReceived(t *testing.T) {
	js, streams := testJetStream(t, 1)
	h := &holdHandler{hold: 300 * time.Millisecond, started: make(chan struct{}, 1), ctxErr: make(chan error, 1)}

	_, ctxErr := consumeOne(t, js, streams[0], h, 5*time.Second)
	if ctxErr != nil {
		t.Fatalf("handler context ended during the drain: %v", ctxErr)
	}

	// Processed during the drain, so acknowledged: nothing is
	// left pending for redelivery.
	cons, err := js.Consumer(context.Background(), streams[0].defs, "hydra-scheduler")
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		info, err := cons.Info(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if info.NumAckPending == 0 && info.AckFloor.Consumer == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not acknowledged: %d pending, ack floor %d", info.NumAckPending, info.AckFloor.Consumer)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestConsume_DrainTimeoutBoundsShutdown(t *testing.T) {
	js, streams := testJetStream(t, 1)
	h := &holdHandler{hold: time.Minute, started: make(chan struct{}, 1), ctxErr: make(chan error, 1)}

	took, ctxErr := consumeOne(t, js, streams[0], h, 200*time.Millisecond)
	if !errors.Is(ctxErr, context.Canceled) {
		t.Fatalf("handler context %v, want cancelled past the drain timeout", ctxErr)
	}
	if took > 3*time.Second {
		t.Fatalf("Consume took %v to return, drain timeout 200ms", took)
	}
}
