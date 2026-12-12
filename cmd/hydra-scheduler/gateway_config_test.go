package main

import (
	"strings"
	"testing"
)

// Without GATEWAY_ADDR, definitions come from the broker: the
// gateway's other settings are refused rather than ignored, and a
// build without the gateway refuses GATEWAY_ADDR.
func TestIngressBroker(t *testing.T) {
	clearSettings(t)
	t.Setenv("SCHEDULE_SOURCES", "SCHEDULES")
	cfg, err := loadConfig()
	if err != nil || cfg.ingress != ingressBroker || cfg.broker.publishOnly {
		t.Fatalf("default: ingress %q publishOnly %v, err %v", cfg.ingress, cfg.broker.publishOnly, err)
	}

	for _, k := range gatewayOnlyEnv {
		clearSettings(t)
		t.Setenv(k, "1")
		if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), k+" is set but GATEWAY_ADDR is not") {
			t.Fatalf("%s without GATEWAY_ADDR: %v", k, err)
		}
	}

	if !gatewayBuilt {
		clearSettings(t)
		t.Setenv("GATEWAY_ADDR", ":8080")
		t.Setenv("GATEWAY_INSECURE", "1")
		if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), "-http image") {
			t.Fatalf("GATEWAY_ADDR without the gateway built: %v", err)
		}
	}
}
