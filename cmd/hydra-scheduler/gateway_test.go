//go:build http

package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage/memory"
)

func TestGatewayConfig(t *testing.T) {
	for _, tc := range []struct {
		env  map[string]string
		want string // error substring; "" succeeds
	}{
		{map[string]string{}, ""},
		{map[string]string{"GATEWAY_ADDR": ":8080"}, "GATEWAY_AUTH_FILE"},
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "1"}, ""},
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "1", "GATEWAY_AUTH_FILE": "a.json"}, "choose one"},
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "yes"}, "GATEWAY_INSECURE"},
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "1", "GATEWAY_TLS_CERT": "c.pem"}, "go together"},
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "1", "GATEWAY_TLS_CLIENT_CA": "ca.pem"}, "needs GATEWAY_TLS_CERT"},
		// One ingress or the other: consuming settings are refused.
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "1", "SCHEDULE_SOURCES": "SCHEDULES"}, "unset SCHEDULE_SOURCES or GATEWAY_ADDR"},
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "1", "STREAMS": "SCHEDULES"}, "SCHEDULE_SOURCES"},
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "1", "SCHEDULE_GROUP": "g"}, "SCHEDULE_GROUP"},
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "1", "SCHEDULE_START_FROM": "all"}, "SCHEDULE_START_FROM"},
		{map[string]string{"GATEWAY_ADDR": ":8080", "GATEWAY_INSECURE": "1", "NATS_SUBJECTS": "schedule.a"}, "NATS_SUBJECTS"},
		{map[string]string{"SCHEDULE_SOURCES": "SCHEDULES", "GATEWAY_INSECURE": "1"}, "GATEWAY_ADDR is not"},
	} {
		clearSettings(t)
		for k, v := range tc.env {
			t.Setenv(k, v)
		}
		cfg, err := loadConfig()
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Fatalf("%v: err %v, want %q", tc.env, err, tc.want)
		}
		if err == nil {
			want := ingressBroker
			if tc.env["GATEWAY_ADDR"] != "" {
				want = ingressHTTP
			}
			if cfg.ingress != want || cfg.broker.publishOnly != (want == ingressHTTP) {
				t.Fatalf("%v: ingress %s publishOnly %v, want %s", tc.env, cfg.ingress, cfg.broker.publishOnly, want)
			}
		}
	}
}

// The gateway serves definitions with the users of its auth
// file, and stops when asked.
func TestStartGateway(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}

	authFile := filepath.Join(t.TempDir(), "auth.json")
	if err := os.WriteFile(authFile, []byte(`{"users":[{"user":"app","password":"pw","permissions":{"publish":{"allow":["schedule.reminders","$HYDRA.INFO.reminders"]}}}]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	store := memory.New()
	b := bridge.New(nopPublisher{})
	svc, err := scheduling.New(scheduling.Config{Store: store, Deliver: b.Deliver})
	if err != nil {
		t.Fatal(err)
	}
	b.Register(svc)
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := svc.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	}()

	cfg := config{shutdownTimeout: time.Second, gateway: gatewayConfig{addr: addr, authFile: authFile}}
	cfg.broker.prefix = "schedule."
	gw, err := startGateway(context.Background(), cfg, b, store, logger.DefaultLogger)
	if err != nil {
		t.Fatal(err)
	}

	put := func(queue, user string) int {
		req, _ := http.NewRequest("PUT", "http://"+addr+"/v1/queues/"+queue+"/schedules/a",
			strings.NewReader(`{"rule":{"type":"interval","expression":"PT1H"}}`))
		req.SetBasicAuth(user, "pw")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if got := put("reminders", "app"); got != 201 {
		t.Fatalf("PUT = %d, want 201", got)
	}
	if got := put("billing", "app"); got != 403 {
		t.Fatalf("PUT on another queue = %d, want 403", got)
	}
	if got := put("reminders", "nobody"); got != 401 {
		t.Fatalf("PUT by an unknown user = %d, want 401", got)
	}
	if _, err := store.LoadSchedule(context.Background(), bridge.ScheduleKey("reminders", "a")); err != nil {
		t.Fatalf("not stored: %v", err)
	}

	// HTTP/2 without TLS too, for a client that speaks it from
	// the start (h2c); the calls above were HTTP/1.1.
	h2c := new(http.Protocols)
	h2c.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: h2c}
	defer tr.CloseIdleConnections()
	resp, err := (&http.Client{Transport: tr}).Get("http://" + addr + "/v1/ping")
	if err != nil {
		t.Fatalf("h2c: %v", err)
	}
	_ = resp.Body.Close()
	if resp.ProtoMajor != 2 || resp.StatusCode != 200 {
		t.Fatalf("h2c: %s %d, want HTTP/2.0 200", resp.Proto, resp.StatusCode)
	}

	var sb strings.Builder
	gw.metrics(&sb)
	if !strings.Contains(sb.String(), `code="201"`) {
		t.Fatalf("metrics:\n%s", sb.String())
	}

	gw.stop()
	if _, err := http.Get("http://" + addr + "/v1/capabilities"); err == nil {
		t.Fatal("gateway still serving after stop")
	}
}

type nopPublisher struct{}

func (nopPublisher) Publish(context.Context, bridge.Message) error { return nil }
