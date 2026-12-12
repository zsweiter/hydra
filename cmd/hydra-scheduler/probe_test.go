package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProbeURL(t *testing.T) {
	for in, want := range map[string]string{
		":8080":          "http://127.0.0.1:8080/readyz",
		"0.0.0.0:8080":   "http://127.0.0.1:8080/readyz",
		"[::]:8080":      "http://[::1]:8080/readyz",
		"127.0.0.1:9000": "http://127.0.0.1:9000/readyz",
		"10.0.0.5:8080":  "http://10.0.0.5:8080/readyz",
	} {
		if got, err := probeURL(in, "/readyz"); err != nil || got != want {
			t.Errorf("probeURL(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := probeURL("8080", "/readyz"); err == nil {
		t.Error("an address without a port was accepted")
	}
}

func TestProbe(t *testing.T) {
	ctx := context.Background()
	status := map[string]int{"/livez": 200, "/readyz": 200, "/healthz": 503}
	var hit []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = append(hit, r.URL.Path)
		if status[r.URL.Path] != 200 {
			http.Error(w, "delivery failing: 2 schedules stalled", status[r.URL.Path])
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")

	t.Setenv("ADMIN_ADDR", addr)
	for _, name := range []string{"-live", "--ready"} {
		if err := probe(ctx, []string{name}); err != nil {
			t.Fatalf("probe %s: %v", name, err)
		}
	}
	err := probe(ctx, []string{"-healthy"})
	if err == nil || !strings.Contains(err.Error(), "stalled") {
		t.Fatalf("probe -healthy = %v, want the reason", err)
	}
	if strings.Join(hit, " ") != "/livez /readyz /healthz" {
		t.Fatalf("paths %v", hit)
	}

	for _, args := range [][]string{nil, {"-bogus"}, {"live"}, {"-live", addr, "extra"}} {
		if err := probe(ctx, args); err == nil || !strings.Contains(err.Error(), "usage") {
			t.Fatalf("probe %v = %v, want usage", args, err)
		}
	}

	t.Setenv("ADMIN_ADDR", "")
	if err := probe(ctx, []string{"-live"}); err == nil {
		t.Fatal("no address accepted")
	}
	if err := probe(ctx, []string{"-live", addr}); err != nil {
		t.Fatalf("address argument: %v", err)
	}
	srv.Close()
	if err := probe(ctx, []string{"-live", addr}); err == nil {
		t.Fatal("closed server reported live")
	}
}
