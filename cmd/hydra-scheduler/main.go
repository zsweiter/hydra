// Command hydra-scheduler is the scheduler of a message broker
// (NATS JetStream for now). It consumes recurrence definitions
// (CloudEvents in binary mode, see docs/CONTRACT.md) published
// under a subject prefix (schedule.notification.billing) and
// publishes their occurrences, with the same body, on the
// subject without it (notification.billing). Builds tagged http
// (the <version>-<store>-http images) can take the definitions
// over HTTP instead (GATEWAY_ADDR, docs/GATEWAY.md): one or the
// other, never both. Messages without a recurrence are
// ignored. An optional internal admin port serves health checks
// and metrics, and subcommands inspect the store (run
// "hydra-scheduler help").
//
// It stores nothing but the schedules: an occurrence is claimed
// once the broker acknowledged it, and published again, with
// backoff, until it is.
//
// Configuration (environment). Settings mean the same on every
// transport; a transport's own carry its name as prefix:
//
//	BROKER_URL    <transport>://<server>[,<server>...]; the scheme picks the
//	                    transport, written once (default: nats://127.0.0.1:4222)
//	SCHEDULE_SOURCES comma-separated streams (topics) where definitions are
//	                    published (required, unless GATEWAY_ADDR)
//	SCHEDULE_PREFIX  prefix marking a definition: one on <prefix><subject>
//	                    schedules occurrences on <subject> (default: schedule.)
//	SCHEDULE_GROUP   consumer group the instances share (default: hydra-scheduler)
//	SCHEDULE_START_FROM new | all, where a new group starts (default: new)
//	CONSUMER_WORKERS definitions processed at once, at most, in order per schedule;
//	                    workers start with the load and stop when idle
//	                    (default: 16, 2 with sqlite)
//	CONSUMER_BATCH   definitions stored per write, at most (default: 256)
//	STORE         sqlite:<path> | redis://<host>:<port>/<db> | redis-cluster://<host>:<port>?addr=<host>:<port>
//	                    | postgres://<user>:<pass>@<host>/<db>
//	                    (default: sqlite:hydra.db in the sqlite build, required otherwise);
//	                    redis URLs take ?prefix=<name> to share a server between deployments
//	SYNC_INTERVAL how often instances sharing a store resync (default: 5s with redis and postgres, off otherwise)
//	CATCHUP_BATCH occurrences a catch_up schedule replays per claim (default: 100)
//	WINDOW        how far ahead schedules are held in memory (default: PT1M)
//	WINDOW_LIMIT  schedules loaded at most per window (default: 10000)
//	MAX_DATA      largest definition body, in bytes; a bigger one is discarded
//	                    (default: 1048576, the NATS max_payload default)
//	FIRE_BATCH    due schedules fired together (default: 512)
//	CLAIM_CONCURRENCY concurrent claim round trips per batch (default: 4)
//	HISTORY_TTL   delete ended, cancelled and archived schedules older than this;
//	                    0 keeps them (default: P7D)
//	HISTORY_REVISIONS archived revisions kept per schedule, newest first;
//	                    0 keeps them all (default: 3)
//	PAYLOAD_CACHE_BYTES data budget, in bytes, of the strong part of the
//	                    payload cache (the payloads of schedules firing
//	                    recently, read again without a store round trip);
//	                    past it payloads are kept weakly, reclaimed by
//	                    the GC when unused; 0 takes the default
//	                    (16777216), 1 keeps only tiny payloads strongly
//	SHUTDOWN_TIMEOUT how long definitions and the batch under way may still take
//	                    once a shutdown starts (default: PT5S)
//	ADMIN_ADDR    internal admin address for /livez, /readyz, /healthz and /metrics (default: off)
//	LOG_FORMAT    json | text (default: json)
//	LOG_LEVEL     debug | info | warn | error (default: info)
//
//	NATS (BROKER_URL nats://, tls://, ws:// or wss://):
//	NATS_SUBJECTS comma-separated subject filters under the prefix, wildcards
//	                    allowed; each stream is consumed through those in it
//	                    (default: <prefix>>)
//	NATS_CREDS          credentials file (JWT + NKey)
//	NATS_NKEY_SEED      NKey seed file
//	NATS_USER, NATS_PASSWORD, NATS_TOKEN
//	NATS_TLS_CA         CA bundle to verify the server
//	NATS_TLS_CERT, NATS_TLS_KEY  client certificate (mutual TLS)
//
//	HTTP gateway (builds tagged http). GATEWAY_ADDR makes it the only
//	way definitions come in: SCHEDULE_SOURCES, SCHEDULE_GROUP,
//	SCHEDULE_START_FROM and NATS_SUBJECTS are then refused, and the
//	broker only publishes occurrences:
//	GATEWAY_ADDR        listen address, e.g. :9000 (default: off)
//	GATEWAY_AUTH_FILE   users, tokens, nkeys or operator, nats-server's
//	                    field names as JSON (required unless GATEWAY_INSECURE=1)
//	GATEWAY_INSECURE    1: no authentication, every permission
//	GATEWAY_TLS_CERT, GATEWAY_TLS_KEY  serve HTTPS
//	GATEWAY_TLS_CLIENT_CA  verify client certificates (verify_and_map)
//	GATEWAY_SUBJECTS    definition subjects written to (default: <prefix>>)
//	GATEWAY_SOURCE      CloudEvents source of REST definitions (default: /hydra/gateway)
//	GATEWAY_BASE_PATH   serve under a path prefix
//
// Settings renamed since 0.2.3 (HYDRA_STORE, NATS_URL, STREAMS,
// SUBJECT_PREFIX, CONSUMER, DELIVER, SUBJECTS) still work, with a
// warning.
//
// Durations are ISO 8601 (PT5S, PT1M, P7D), like the contract's.
//
// Several instances can run against the same Redis (Valkey,
// Dragonfly) or PostgreSQL store: they split the schedules into
// shards, and each occurrence is claimed atomically, so it is
// claimed once even while instances join or leave. SQLite is for
// a single instance.
//
// Each store is compiled in through a build tag (sqlite, redis
// or postgres), so released binaries carry a single store; a
// build without tags includes all of them.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/scheduling"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	args := os.Args[1:]
	if len(args) > 0 {
		switch args[0] {
		case "help", "-h", "--help":
			fmt.Println(adminUsage)
			return
		case "version", "--version":
			fmt.Println(version)
			return
		}
		if args[0] == "probe" {
			if err := probe(ctx, args[1:]); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		}
		if err := admin(ctx, args, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	log, err := newLogger()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := run(ctx, log); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(ctx context.Context, log logger.Logger) error {
	cfg, err := loadConfig()
	warnDeprecatedEnv(log)
	if err != nil {
		return err
	}

	setMemoryLimit(log)
	if cfg.ingress == ingressBroker && len(cfg.broker.sources) == 0 {
		return errors.New("SCHEDULE_SOURCES is required (or, in a build with the HTTP gateway, GATEWAY_ADDR to take definitions over HTTP)")
	}

	// Shutdown, on SIGTERM or SIGINT, runs in this order, the
	// deferred calls last first:
	//  1. no new definition is taken and no new batch fired;
	//     those under way finish within SHUTDOWN_TIMEOUT (the
	//     rest are redelivered, or fired again: at least once);
	//  2. the instance leaves the cluster, so the others take
	//     its shards on their next sync;
	//  3. the broker flushes its acknowledgements and
	//     disconnects; then the store closes.
	store, err := openStore(cfg.store)
	if err != nil {
		return err
	}

	defer func() {
		if err := store.Close(); err != nil {
			log.Error(fmt.Errorf("close store: %w", err))
		}
	}()

	br, err := cfg.transport.open(ctx, cfg.broker, log)
	if err != nil {
		return err
	}
	defer func() {
		closing, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		br.Close(closing)
	}()

	b := bridge.New(br.Publisher(), bridge.WithPrefix(cfg.broker.prefix), bridge.WithLogger(log), bridge.WithMaxData(cfg.maxData))
	svc, err := scheduling.New(scheduling.Config{
		Store:              store,
		Deliver:            b.Deliver,
		Logger:             log,
		SyncInterval:       cfg.syncInterval,
		CatchUpBatch:       cfg.catchUpBatch,
		Window:             cfg.window,
		WindowLimit:        cfg.windowLimit,
		FireBatch:          cfg.fireBatch,
		ClaimConcurrency:   cfg.concurrency,
		HistoryTTL:         cfg.historyTTL,
		HistoryRevisions:   cfg.historyRevisions,
		PayloadCacheBudget: cfg.payloadCacheBudget,
		DrainTimeout:       cfg.shutdownTimeout,
	})
	if err != nil {
		return err
	}
	b.Register(svc)

	if err := svc.Start(ctx); err != nil {
		return fmt.Errorf("start scheduler: %w", err)
	}
	defer func() {
		// The batch under way drains from the signal on, so
		// this waits SHUTDOWN_TIMEOUT at most, plus the leave.
		stopping, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout+closeTimeout)
		defer cancel()
		if err := svc.Stop(stopping); err != nil {
			log.Error(fmt.Errorf("stop scheduler: %w", err))
		}
	}()

	// Definitions come over HTTP or from the broker, never both.
	var gw *gatewayServer
	if cfg.ingress == ingressHTTP {
		if gw, err = startGateway(ctx, cfg, b, store, log); err != nil {
			return err
		}
		// Deferred after the scheduler's stop, so it runs first:
		// no new definitions, then those under way are saved.
		defer gw.stop()
	}

	if cfg.adminAddr != "" {
		ops := &opsServer{broker: br, store: store, svc: svc, bridge: b, ingress: cfg.ingress}
		if gw != nil {
			ops.gateway = gw.metrics
		}
		go ops.serve(ctx, cfg.adminAddr, log)
	}
	if cfg.pprofAddr != "" {
		go servePprof(ctx, cfg.pprofAddr, log)
	}

	tzSource, tzVersion := tzdataSource()
	if tzSource == "none" {
		log.Warn("no zone database: rules with a timezone other than UTC are rejected; build with -tags timetzdata or set ZONEINFO", logger.Fields{"event": "tzdata_missing"})
	}

	log.Info("hydra-scheduler started", logger.Fields{
		"tzdata": tzSource, "tzdata_version": tzVersion,
		"version": version, "transport": cfg.transport.name, "ingress": cfg.ingress, "sources": cfg.broker.sources,
		"prefix": cfg.broker.prefix, "group": cfg.broker.group, "max_data": cfg.maxData,
		"sync_interval": cfg.syncInterval.String(), "history_ttl": cfg.historyTTL.String(),
		"history_revisions": cfg.historyRevisions,
	})

	// Store open, broker connected, schedules loaded: ready.
	if err := sdNotify("READY=1"); err != nil {
		log.Warn("systemd notify failed", logger.Fields{"error": err.Error()})
	}

	stopping := context.AfterFunc(ctx, func() {
		if err := sdNotify("STOPPING=1"); err != nil {
			log.Warn("systemd notify failed", logger.Fields{"error": err.Error()})
		}
		log.Info("shutting down", logger.Fields{"timeout": cfg.shutdownTimeout.String()})
	})
	defer stopping()

	if gw != nil {
		select {
		case <-ctx.Done():
			return nil
		case err := <-gw.failed:
			return err
		}
	}

	return br.Consume(ctx, b)
}

// closeTimeout bounds each step after the drain: leaving the
// cluster, and closing the broker.
const closeTimeout = 2 * time.Second
