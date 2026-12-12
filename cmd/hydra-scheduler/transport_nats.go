package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/bridge"
	natsbroker "github.com/zsweiter/hydra/broker/nats"
	"github.com/zsweiter/hydra/pkg/logger"
)

// NATS JetStream: sources are streams, the group is a durable
// consumer. Its own settings: NATS_SUBJECTS, NATS_CREDS,
// NATS_NKEY_SEED, NATS_USER, NATS_PASSWORD, NATS_TOKEN,
// NATS_TLS_CA, NATS_TLS_CERT and NATS_TLS_KEY.
func init() {
	registerTransport(&transport{name: "nats", schemes: []string{"nats", "tls", "ws", "wss"}, open: openNATS, consumeEnv: []string{"NATS_SUBJECTS"}})
}

type natsBroker struct {
	cfg      brokerConfig
	subjects []string
	nc       *nats.Conn
	js       jetstream.JetStream
	health   *natsbroker.Health
	log      logger.Logger
}

func openNATS(_ context.Context, cfg brokerConfig, log logger.Logger) (broker, error) {
	// Subjects are hierarchical: the prefix is whole tokens, so
	// schedule.> holds every definition and nothing else.
	if !strings.HasSuffix(cfg.prefix, ".") || strings.HasPrefix(cfg.prefix, ".") || strings.ContainsAny(cfg.prefix, "*>") {
		return nil, fmt.Errorf("SCHEDULE_PREFIX must be literal NATS subject tokens ending in a dot (e.g. schedule.), got %q", cfg.prefix)
	}
	subjects := splitList(getenv("NATS_SUBJECTS"))
	if len(subjects) == 0 && !cfg.publishOnly {
		subjects = []string{cfg.prefix + ">"}
	}
	for _, s := range subjects {
		if !strings.HasPrefix(s, cfg.prefix) {
			return nil, fmt.Errorf("NATS_SUBJECTS: %s is outside SCHEDULE_PREFIX %s", s, cfg.prefix)
		}
	}

	nc, err := nats.Connect(strings.Join(cfg.urls, ","), natsOptions(log)...)
	if err != nil {
		return nil, fmt.Errorf("connect nats: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("jetstream: %w", err)
	}
	return &natsBroker{cfg: cfg, subjects: subjects, nc: nc, js: js, health: &natsbroker.Health{}, log: log}, nil
}

func (n *natsBroker) Publisher() bridge.Publisher { return natsbroker.NewPublisher(n.js) }

func (n *natsBroker) Consume(ctx context.Context, h handler) error {
	return natsbroker.Consume(ctx, n.js, natsbroker.Config{
		Streams:      n.cfg.sources,
		Subjects:     n.subjects,
		Consumer:     n.cfg.group,
		DeliverAll:   n.cfg.fromStart,
		Workers:      n.cfg.workers,
		Batch:        n.cfg.batch,
		DrainTimeout: n.cfg.drain,
		Health:       n.health,
		Logger:       n.log,
	}, h)
}

func (n *natsBroker) NotReady() string {
	if !n.nc.IsConnected() {
		return "nats: " + n.nc.Status().String()
	}

	if n.cfg.publishOnly {
		return ""
	}

	if down := n.health.Down(); len(down) > 0 {
		return "not consuming: " + strings.Join(down, ",")
	}

	return ""
}

func (n *natsBroker) WriteMetrics(w io.Writer) {
	connected := 0.0
	if n.nc.IsConnected() {
		connected = 1
	}

	writeGauge(w, "hydra_nats_connected", "Whether the NATS connection is up.", connected)
	writeCounter(w, "hydra_nats_reconnects_total", "Times the NATS connection was re-established.", int64(n.nc.Stats().Reconnects))
	if n.cfg.publishOnly {
		return // no consumer: its metrics would only read as down
	}

	writeGauge(w, "hydra_streams_down", "Streams not being consumed: not created yet, or whose consumer is being recreated.", float64(len(n.health.Down())))
	writeGauge(w, "hydra_consumer_workers", "Consumer workers running: they start with the load and stop when idle.", float64(n.health.Workers()))
	writeCounter(w, "hydra_group_barrier_waits_total", "Times a change of a group waited for the definitions published before it.", n.health.BarrierWaits())
	writeCounter(w, "hydra_group_barrier_timeouts_total", "Changes of a group applied before the definitions published earlier, past the wait.", n.health.BarrierTimeouts())
	writeCounter(w, "hydra_consumer_restarts_total", "Consumers created again after being lost (deleted, or their stream recreated).", n.health.Restarts())
}

// Close drains the connection: acknowledgements still buffered
// reach the server, so what was processed is not redelivered.
func (n *natsBroker) Close(ctx context.Context) {
	closed := n.nc.StatusChanged(nats.CLOSED)
	if err := n.nc.Drain(); err != nil {
		n.nc.Close()
		return
	}
	select {
	case <-closed:
	case <-ctx.Done():
		n.log.Warn("nats drain timed out", logger.Fields{"component": "nats"})
		n.nc.Close()
	}
}

// natsOptions builds connection options from the environment.
// Credentials and TLS files are read by the NATS client.
func natsOptions(log logger.Logger) []nats.Option {
	log = log.With(logger.Fields{"component": "nats"})
	opts := []nats.Option{
		nats.Name("hydra-scheduler"),
		nats.MaxReconnects(-1),
		nats.RetryOnFailedConnect(true),
		// While disconnected nothing is consumed or published;
		// occurrences due meanwhile are retried, not lost.
		// A disconnection without error is our own close.
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				log.Warn("disconnected", logger.Fields{"error": err.Error()})
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			log.Info("reconnected", logger.Fields{"url": nc.ConnectedUrlRedacted()})
		}),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			fields := logger.Fields{}
			if sub != nil {
				fields["subject"] = sub.Subject
			}
			log.Error(err, fields)
		}),
	}

	if creds := os.Getenv("NATS_CREDS"); creds != "" {
		opts = append(opts, nats.UserCredentials(creds))
	}
	if seed := os.Getenv("NATS_NKEY_SEED"); seed != "" {
		if opt, err := nats.NkeyOptionFromSeed(seed); err == nil {
			opts = append(opts, opt)
		} else {
			// Surfaced by Connect through an always-failing option.
			opts = append(opts, func(*nats.Options) error { return fmt.Errorf("NATS_NKEY_SEED: %w", err) })
		}
	}
	if user := os.Getenv("NATS_USER"); user != "" {
		opts = append(opts, nats.UserInfo(user, os.Getenv("NATS_PASSWORD")))
	}
	if token := os.Getenv("NATS_TOKEN"); token != "" {
		opts = append(opts, nats.Token(token))
	}
	if ca := os.Getenv("NATS_TLS_CA"); ca != "" {
		opts = append(opts, nats.RootCAs(ca))
	}
	if cert, key := os.Getenv("NATS_TLS_CERT"), os.Getenv("NATS_TLS_KEY"); cert != "" || key != "" {
		opts = append(opts, nats.ClientCert(cert, key))
	}

	return opts
}
