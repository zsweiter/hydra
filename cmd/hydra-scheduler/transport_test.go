package main

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/zsweiter/hydra/pkg/logger"
)

// clearSettings unsets the settings loadConfig reads, new and
// legacy names, so the host environment does not leak in.
func clearSettings(t *testing.T) {
	t.Helper()
	clear(deprecatedEnv)
	clear(ignoredEnv)
	for key, legacy := range renamedEnv {
		t.Setenv(key, "")
		for _, old := range legacy {
			t.Setenv(old, "")
		}
	}

	for _, key := range append([]string{"STORE", "SHUTDOWN_TIMEOUT", "WINDOW", "GATEWAY_ADDR"}, gatewayOnlyEnv...) {
		t.Setenv(key, "")
		t.Setenv(legacyPrefix+key, "")
	}

	t.Setenv("STORE", "sqlite:x.db")
}

func TestParseBrokerURL(t *testing.T) {
	for _, tc := range []struct {
		in, transport string
		urls          []string
	}{
		{"nats://n1:4222", "nats", []string{"nats://n1:4222"}},
		// The scheme is written once.
		{"nats://n1:4222,n2:4222, n3:4222", "nats", []string{"nats://n1:4222", "nats://n2:4222", "nats://n3:4222"}},
		// A server may carry its own.
		{"tls://n1:4222,nats://n2:4222", "nats", []string{"tls://n1:4222", "nats://n2:4222"}},
		{"nats://user:pass@n1:4222", "nats", []string{"nats://user:pass@n1:4222"}},
	} {
		tr, urls, err := parseBrokerURL(tc.in)
		if err != nil {
			t.Fatalf("%s: %v", tc.in, err)
		}
		if tr.name != tc.transport || !slices.Equal(urls, tc.urls) {
			t.Fatalf("%s: %s %q, want %s %q", tc.in, tr.name, urls, tc.transport, tc.urls)
		}
	}

	for in, want := range map[string]string{
		"n1:4222":          "needs a scheme",
		"://n1:4222":       "needs a scheme",
		"kafka://k1:9092":  `transport "kafka" is not supported; this build supports: nats`,
		"amqp://rmq:5672/": `transport "amqp" is not supported`,
	} {
		if _, _, err := parseBrokerURL(in); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: %v, want %q", in, err, want)
		}
	}
}

func TestLoadConfigNormalized(t *testing.T) {
	clearSettings(t)
	t.Setenv("BROKER_URL", "nats://n1:4222,n2:4222")
	t.Setenv("SCHEDULE_SOURCES", "SCHEDULES, BILLING")
	t.Setenv("SCHEDULE_PREFIX", "plan.")
	t.Setenv("SCHEDULE_GROUP", "billing-scheduler")
	t.Setenv("SCHEDULE_START_FROM", "all")
	t.Setenv("SHUTDOWN_TIMEOUT", "PT20S")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	b := cfg.broker
	if cfg.transport.name != "nats" || !slices.Equal(b.urls, []string{"nats://n1:4222", "nats://n2:4222"}) ||
		!slices.Equal(b.sources, []string{"SCHEDULES", "BILLING"}) || b.prefix != "plan." ||
		b.group != "billing-scheduler" || !b.fromStart || cfg.shutdownTimeout.Seconds() != 20 || b.drain != cfg.shutdownTimeout {
		t.Fatalf("config %+v, broker %+v", cfg, b)
	}
	if len(deprecatedEnv) != 0 {
		t.Fatalf("new names reported as legacy: %v", deprecatedEnv)
	}
}

func TestLoadConfigDefaults(t *testing.T) {
	clearSettings(t)
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	b := cfg.broker
	if !slices.Equal(b.urls, []string{defaultBrokerURL}) || b.prefix != "schedule." || b.group != "hydra-scheduler" ||
		b.fromStart || cfg.shutdownTimeout.Seconds() != 5 {
		t.Fatalf("defaults: %+v, %+v", cfg, b)
	}
}

// Deployments of 0.2.3 (HYDRA_*) and 0.2.4 (STREAMS, NATS_URL...)
// keep working.
func TestLoadConfigLegacyNames(t *testing.T) {
	clearSettings(t)
	t.Setenv("NATS_URL", "legacy:4222") // NATS_URL could leave the scheme out
	t.Setenv("HYDRA_STREAMS", "OLD")
	t.Setenv("STREAMS", "SCHEDULES") // 0.2.4 name, over 0.2.3's
	t.Setenv("HYDRA_SUBJECT_PREFIX", "plan.")
	t.Setenv("CONSUMER", "g")
	t.Setenv("DELIVER", "all")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	b := cfg.broker
	if !slices.Equal(b.urls, []string{"nats://legacy:4222"}) || !slices.Equal(b.sources, []string{"SCHEDULES"}) ||
		b.prefix != "plan." || b.group != "g" || !b.fromStart {
		t.Fatalf("legacy names: %+v", b)
	}
	for old, key := range map[string]string{
		"NATS_URL": "BROKER_URL", "STREAMS": "SCHEDULE_SOURCES", "HYDRA_SUBJECT_PREFIX": "SCHEDULE_PREFIX",
		"CONSUMER": "SCHEDULE_GROUP", "DELIVER": "SCHEDULE_START_FROM",
	} {
		if deprecatedEnv[old] != key {
			t.Errorf("%s not reported as replaced by %s: %v", old, key, deprecatedEnv)
		}
	}
	if ignoredEnv["HYDRA_STREAMS"] != "SCHEDULE_SOURCES" {
		t.Errorf("HYDRA_STREAMS, shadowed by STREAMS, not reported as ignored: %v", ignoredEnv)
	}
}

func TestLoadConfigRejects(t *testing.T) {
	for key, value := range map[string]string{
		"BROKER_URL":          "kafka://k1:9092",
		"SCHEDULE_START_FROM": "oldest",
		"SCHEDULE_PREFIX":     "a b.",
		"SHUTDOWN_TIMEOUT":    "0",
	} {
		clearSettings(t)
		t.Setenv(key, value)
		if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("%s=%s: %v", key, value, err)
		}
	}
}

// NATS checks its own settings before connecting.
func TestOpenNATSValidates(t *testing.T) {
	for _, tc := range []struct{ prefix, subjects, want string }{
		{"schedule", "", "SCHEDULE_PREFIX"},
		{"schedule.>.", "", "SCHEDULE_PREFIX"},
		{"schedule.", "other.>", "NATS_SUBJECTS: other.> is outside"},
	} {
		clearSettings(t)
		t.Setenv("NATS_SUBJECTS", tc.subjects)
		_, err := openNATS(context.Background(), brokerConfig{prefix: tc.prefix, urls: []string{"nats://127.0.0.1:1"}}, logger.Nop())
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("prefix %q, subjects %q: %v, want %q", tc.prefix, tc.subjects, err, tc.want)
		}
	}
}
