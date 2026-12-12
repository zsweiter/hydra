package main

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/pkg/logger"
)

// A transport is a message broker hydra-scheduler consumes
// definitions from and publishes occurrences to. The scheme of
// BROKER_URL picks it (nats://), the SCHEDULE_* settings mean
// the same on every transport, and a transport's own settings
// carry its name as prefix (NATS_CREDS), like the options of a
// NestJS microservice transport.
type transport struct {
	name    string
	schemes []string
	open    func(ctx context.Context, cfg brokerConfig, log logger.Logger) (broker, error)
	// consumeEnv are its settings that only consuming uses,
	// refused when definitions come over HTTP.
	consumeEnv []string
}

// brokerConfig holds the settings every transport takes.
type brokerConfig struct {
	// urls are the servers of BROKER_URL, each with its scheme.
	urls []string
	// sources are where definitions are published
	// (SCHEDULE_SOURCES): NATS streams, Kafka topics...
	sources []string
	// prefix marks an event as a definition (SCHEDULE_PREFIX):
	// one on <prefix><subject> schedules occurrences on
	// <subject>, so occurrences are never read back.
	prefix string
	// group is the consumer group the instances share
	// (SCHEDULE_GROUP), so each definition is processed once.
	group string
	// fromStart makes a new group start from the oldest
	// definition retained instead of new ones
	// (SCHEDULE_START_FROM=all).
	fromStart bool
	// workers and batch: definitions processed at once, and per
	// store write (CONSUMER_WORKERS, CONSUMER_BATCH).
	workers, batch int
	// drain bounds how long definitions already received are
	// still processed once shutdown starts (SHUTDOWN_TIMEOUT).
	drain time.Duration
	// publishOnly: definitions come over HTTP (GATEWAY_ADDR),
	// so the broker only publishes occurrences and Consume is
	// never called.
	publishOnly bool
}

// broker is a connected transport.
type broker interface {
	// Publisher publishes occurrences.
	Publisher() bridge.Publisher
	// Consume feeds definitions to h until ctx ends, then
	// finishes those already received within brokerConfig.drain.
	Consume(ctx context.Context, h handler) error
	// NotReady returns why it cannot consume or publish (only
	// publish when publishOnly), or "".
	NotReady() string
	// WriteMetrics writes its own metrics in the Prometheus
	// text format.
	WriteMetrics(w io.Writer)
	// Close flushes what is pending (acknowledgements) and
	// disconnects, within ctx.
	Close(ctx context.Context)
}

// handler processes inbound messages: a *bridge.Bridge.
type handler interface {
	Handle(ctx context.Context, msgs []bridge.Message) []bridge.Result
	Key(msg bridge.Message) string
}

var transports []*transport

func registerTransport(t *transport) { transports = append(transports, t) }

func supportedTransports() string {
	var schemes []string
	for _, t := range transports {
		schemes = append(schemes, t.schemes...)
	}
	return strings.Join(schemes, ", ")
}

// parseBrokerURL splits BROKER_URL into its transport and
// servers. The scheme names the transport, so it is written
// once: servers after the first, comma-separated, take its
// scheme unless they carry their own
// (nats://n1:4222,n2:4222 is nats://n1:4222 and nats://n2:4222).
func parseBrokerURL(raw string) (*transport, []string, error) {
	scheme, _, ok := strings.Cut(raw, "://")
	if !ok || scheme == "" {
		return nil, nil, fmt.Errorf("BROKER_URL needs a scheme naming the transport (e.g. nats://localhost:4222), got %q", raw)
	}
	var t *transport
	for _, c := range transports {
		if slices.Contains(c.schemes, scheme) {
			t = c
			break
		}
	}
	if t == nil {
		return nil, nil, fmt.Errorf("BROKER_URL: transport %q is not supported; this build supports: %s", scheme, supportedTransports())
	}

	var urls []string
	for _, u := range splitList(raw) {
		if !strings.Contains(u, "://") {
			u = scheme + "://" + u
		}
		urls = append(urls, u)
	}

	return t, urls, nil
}
