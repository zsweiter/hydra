//go:build http && (sqlite || !(redis || postgres))

package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/pkg/logger"
)

// fakeBroker records what run asks of it.
type fakeBroker struct {
	cfg      brokerConfig
	consumed chan struct{}
}

func (f *fakeBroker) Publisher() bridge.Publisher { return nopPublisher{} }
func (f *fakeBroker) Consume(ctx context.Context, _ handler) error {
	close(f.consumed)
	<-ctx.Done()
	return nil
}
func (f *fakeBroker) NotReady() string       { return "" }
func (f *fakeBroker) WriteMetrics(io.Writer) {}
func (f *fakeBroker) Close(context.Context)  {}

// With GATEWAY_ADDR, definitions come only over HTTP: run serves
// the gateway, opens the broker to publish only, and never
// consumes from it.
func TestRunHTTPIngress(t *testing.T) {
	fake := &fakeBroker{consumed: make(chan struct{})}
	opened := make(chan brokerConfig, 1)
	registerTransport(&transport{name: "fake", schemes: []string{"fake"}, open: func(_ context.Context, cfg brokerConfig, _ logger.Logger) (broker, error) {
		opened <- cfg
		fake.cfg = cfg
		return fake, nil
	}})
	t.Cleanup(func() { transports = transports[:len(transports)-1] })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}

	clearSettings(t)
	t.Setenv("BROKER_URL", "fake://x")
	t.Setenv("STORE", "sqlite:"+filepath.Join(t.TempDir(), "hydra.db"))
	t.Setenv("GATEWAY_ADDR", addr)
	t.Setenv("GATEWAY_INSECURE", "1")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, logger.DefaultLogger) }()

	if cfg := <-opened; !cfg.publishOnly {
		t.Fatal("broker opened to consume")
	}

	var code int
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		req, _ := http.NewRequest("PUT", "http://"+addr+"/v1/queues/reminders/schedules/a",
			strings.NewReader(`{"rule":{"type":"interval","expression":"PT1H"}}`))
		if resp, err := http.DefaultClient.Do(req); err == nil {
			code = resp.StatusCode
			_ = resp.Body.Close()
			break
		}
	}
	if code != 201 {
		t.Fatalf("PUT = %d, want 201", code)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return")
	}
	select {
	case <-fake.consumed:
		t.Fatal("Consume called with GATEWAY_ADDR set")
	default:
	}
}
