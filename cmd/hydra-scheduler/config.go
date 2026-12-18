package main

import (
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

type config struct {
	transport          *transport
	broker             brokerConfig
	store              string
	syncInterval       time.Duration
	maxData            int
	adminAddr          string
	catchUpBatch       int
	window             time.Duration
	windowLimit        int
	fireBatch          int
	concurrency        int
	historyTTL         time.Duration
	historyRevisions   int
	payloadCacheBudget int
	shutdownTimeout    time.Duration
	pprofAddr          string
	gateway            gatewayConfig
	// ingress is where definitions come from: ingressBroker,
	// or ingressHTTP with GATEWAY_ADDR. Never both.
	ingress string
}

// defaultBrokerURL is the BROKER_URL used when unset.
const defaultBrokerURL = "nats://127.0.0.1:4222"

func loadConfig() (config, error) {
	cfg := config{
		broker: brokerConfig{
			sources: splitList(getenv("SCHEDULE_SOURCES")),
			prefix:  env("SCHEDULE_PREFIX", contract.DefinitionPrefix),
			group:   env("SCHEDULE_GROUP", "hydra-scheduler"),
		},
		store:     env("STORE", defaultStore),
		adminAddr: getenv("ADMIN_ADDR"),
		pprofAddr: getenv("PPROF_ADDR"),
	}

	rawURL := env("BROKER_URL", defaultBrokerURL)
	// NATS_URL, its legacy name, could leave the scheme out.
	if _, legacy := deprecatedEnv["NATS_URL"]; legacy && !strings.Contains(rawURL, "://") {
		rawURL = "nats://" + rawURL
	}
	var err error
	if cfg.transport, cfg.broker.urls, err = parseBrokerURL(rawURL); err != nil {
		return cfg, err
	}

	if p := cfg.broker.prefix; strings.ContainsFunc(p, unicode.IsSpace) {
		return cfg, fmt.Errorf("SCHEDULE_PREFIX must not contain spaces, got %q", p)
	}

	switch from := env("SCHEDULE_START_FROM", "new"); from {
	case "new", "all":
		cfg.broker.fromStart = from == "all"
	default:
		return cfg, fmt.Errorf("SCHEDULE_START_FROM must be new or all, got %q", from)
	}

	if cfg.store == "" {
		return cfg, fmt.Errorf("STORE is required; this build supports: %s", supportedStores())
	}

	// Stores shared by several instances resync by default.
	// SQLite has a single writer, so more than two workers only
	// queue for it.
	// A single writer gains nothing from concurrent claims:
	// each would only queue and pay its own commit.
	defaultSync, defaultWorkers, defaultConcurrency := "0", "2", "1"
	if d := findDriver(cfg.store); d != nil && d.shared {
		defaultSync, defaultWorkers, defaultConcurrency = "PT5S", "16", "4"
	}

	ints := []struct {
		name, fallback string
		dst            *int
	}{
		{"CONSUMER_WORKERS", defaultWorkers, &cfg.broker.workers},
		{"CONSUMER_BATCH", "256", &cfg.broker.batch},
		{"CATCHUP_BATCH", "100", &cfg.catchUpBatch},
		{"WINDOW_LIMIT", "10000", &cfg.windowLimit},
		{"FIRE_BATCH", "512", &cfg.fireBatch},
		{"CLAIM_CONCURRENCY", defaultConcurrency, &cfg.concurrency},
		{"MAX_DATA", fmt.Sprint(bridge.DefaultMaxData), &cfg.maxData},
	}
	for _, v := range ints {
		if *v.dst, err = strconv.Atoi(env(v.name, v.fallback)); err != nil || *v.dst <= 0 {
			return cfg, fmt.Errorf("%s must be a positive integer", v.name)
		}
	}

	durations := []struct {
		name, fallback string
		dst            *time.Duration
		positive       bool
	}{
		{"SYNC_INTERVAL", defaultSync, &cfg.syncInterval, false},
		{"WINDOW", "PT1M", &cfg.window, true},
		{"HISTORY_TTL", "P7D", &cfg.historyTTL, false},
		{"SHUTDOWN_TIMEOUT", "PT5S", &cfg.shutdownTimeout, true},
	}

	for _, v := range durations {
		d, err := parseDuration(env(v.name, v.fallback))
		if err != nil || d < 0 || (v.positive && d == 0) {
			return cfg, fmt.Errorf("%s must be a non-negative ISO 8601 duration (e.g. PT5S, P7D)", v.name)
		}
		*v.dst = d
	}

	// 0 keeps every archived revision.
	if cfg.historyRevisions, err = strconv.Atoi(env("HISTORY_REVISIONS", "3")); err != nil || cfg.historyRevisions < 0 {
		return cfg, fmt.Errorf("HISTORY_REVISIONS must be a non-negative integer")
	}

	// 1 keeps only tiny payloads strongly; 0 takes the default.
	if cfg.payloadCacheBudget, err = strconv.Atoi(env("PAYLOAD_CACHE_BYTES", "0")); err != nil || cfg.payloadCacheBudget < 0 {
		return cfg, fmt.Errorf("PAYLOAD_CACHE_BYTES must be a non-negative integer")
	}

	cfg.broker.drain = cfg.shutdownTimeout
	if cfg.gateway, err = loadGatewayConfig(); err != nil {
		return cfg, err
	}

	cfg.ingress = ingressBroker
	if cfg.gateway.addr != "" {
		cfg.ingress = ingressHTTP
		cfg.broker.publishOnly = true
		for _, k := range append(slices.Clone(brokerConsumeEnv), cfg.transport.consumeEnv...) {
			if getenv(k) != "" {
				return cfg, fmt.Errorf("%s consumes definitions from the broker, but GATEWAY_ADDR takes them over HTTP: one or the other, unset %s or GATEWAY_ADDR", k, k)
			}
		}
	}

	return cfg, nil
}

// parseDuration reads an ISO 8601 duration, like the contract,
// or a Go one ("5s"); "0" is zero.
func parseDuration(s string) (time.Duration, error) {
	if s == "0" {
		return 0, nil
	}
	if d, err := contract.ParseDuration(s); err == nil {
		return d, nil
	}
	return time.ParseDuration(s)
}

// newLogger builds the process logger from LOG_FORMAT
// (json, the default, or text) and LOG_LEVEL.
func newLogger() (logger.Logger, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(env("LOG_LEVEL", "info"))); err != nil {
		return nil, fmt.Errorf("LOG_LEVEL: %w", err)
	}
	opts := &slog.HandlerOptions{Level: level}

	var handler slog.Handler
	switch format := env("LOG_FORMAT", "json"); format {
	case "json":
		handler = slog.NewJSONHandler(os.Stdout, opts)
	case "text":
		handler = slog.NewTextHandler(os.Stdout, opts)
	default:
		return nil, fmt.Errorf("LOG_FORMAT must be json or text, got %q", format)
	}

	return logger.NewSlog(slog.New(handler)), nil
}

// storeDriver opens one kind of STORE. Each store is
// compiled in through its build tag (store_*.go), so a binary
// built for one store carries none of the others' code.
type storeDriver struct {
	name     string
	prefixes []string
	// shared marks stores several instances can use at once.
	shared bool
	open   func(dsn string) (storage.ScheduleStore, error)
}

var drivers []storeDriver

// defaultStore is the STORE used when unset; only the
// SQLite build has one.
var defaultStore string

func registerStore(d storeDriver) { drivers = append(drivers, d) }

func findDriver(dsn string) *storeDriver {
	for i, d := range drivers {
		for _, p := range d.prefixes {
			if strings.HasPrefix(dsn, p) {
				return &drivers[i]
			}
		}
	}

	return nil
}

func supportedStores() string {
	var names []string
	for _, d := range drivers {
		names = append(names, d.name)
	}

	return strings.Join(names, ", ")
}

func openStore(dsn string) (storage.ScheduleStore, error) {
	d := findDriver(dsn)
	if d == nil {
		return nil, fmt.Errorf("unsupported STORE %q; this build supports: %s", dsn, supportedStores())
	}

	s, err := d.open(dsn)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", d.name, err)
	}

	return s, nil
}

func env(key, fallback string) string {
	if v := getenv(key); v != "" {
		return v
	}

	return fallback
}

// legacyPrefix is the prefix every setting had up to 0.2.3.
const legacyPrefix = "HYDRA_"

// renamedEnv maps a renamed setting to its legacy names, newest
// first. A setting not listed was only legacyPrefix + its name.
var renamedEnv = map[string][]string{
	"ADMIN_ADDR":          {"HYDRA_HTTP_ADDR"},
	"BROKER_URL":          {"NATS_URL"},
	"SCHEDULE_SOURCES":    {"STREAMS", "HYDRA_STREAMS"},
	"SCHEDULE_PREFIX":     {"SUBJECT_PREFIX", "HYDRA_SUBJECT_PREFIX"},
	"SCHEDULE_GROUP":      {"CONSUMER", "HYDRA_CONSUMER"},
	"SCHEDULE_START_FROM": {"DELIVER", "HYDRA_DELIVER"},
	"NATS_SUBJECTS":       {"SUBJECTS", "HYDRA_SUBJECTS"},
}

// deprecatedEnv maps the legacy names found set to their
// replacement, and ignoredEnv the ones set to another value
// beside their replacement (the image sets ADMIN_ADDR, so a
// HYDRA_HTTP_ADDR override from 0.2.3 lands here). Both are
// logged once the logger exists (see warnDeprecatedEnv).
var (
	deprecatedEnv = map[string]string{}
	ignoredEnv    = map[string]string{}
)

// getenv reads a setting. A deployment still using a legacy
// name (HYDRA_STORE for STORE, STREAMS for SCHEDULE_SOURCES)
// keeps working, with a warning; the new name wins when both
// are set, and the first legacy name listed over the others.
func getenv(key string) string {
	v := os.Getenv(key)
	legacy, renamed := renamedEnv[key]
	if !renamed {
		legacy = []string{legacyPrefix + key}
	}
	for _, old := range legacy {
		ov := os.Getenv(old)
		switch {
		case ov == "":
		case v == "":
			deprecatedEnv[old] = key
			v = ov
		case ov != v:
			ignoredEnv[old] = key
		}
	}
	return v
}

// warnDeprecatedEnv logs the legacy names in use or ignored.
func warnDeprecatedEnv(log logger.Logger) {
	for old, key := range deprecatedEnv {
		log.Warn("deprecated setting: use the new name", logger.Fields{"set": old, "use": key})
	}
	for old, key := range ignoredEnv {
		log.Warn("legacy setting ignored: the new name is set", logger.Fields{"ignored": old, "value_from": key})
	}
}

func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}

	return out
}
