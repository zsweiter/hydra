package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"
)

// probes are the checks a running scheduler answers on its admin
// port (ADMIN_ADDR), from least to most demanding:
//
//	probe -live     the process answers                        /livez
//	probe -ready    NATS connected, streams consumed (unless   /readyz
//	                definitions come over HTTP), store up
//	probe -healthy  ready, and no schedule's delivery stalled  /healthz
var probes = map[string]string{
	"-live":    "/livez",
	"-ready":   "/readyz",
	"-healthy": "/healthz",
}

const probeUsage = "usage: hydra-scheduler probe -live | -ready | -healthy [addr]"

// probe runs `hydra-scheduler probe <check> [addr]` against the
// scheduler on ADMIN_ADDR, or on addr (host:port), and returns
// nil when it answers 2xx: exit status 0 for a container
// HEALTHCHECK, a Kubernetes exec probe or a script. --live is
// accepted for -live.
func probe(ctx context.Context, args []string) error {
	if len(args) == 0 || len(args) > 2 {
		return errors.New(probeUsage)
	}

	name := args[0]
	if strings.HasPrefix(name, "--") {
		name = name[1:]
	}

	path, ok := probes[name]
	if !ok {
		return fmt.Errorf("unknown probe %q\n%s", args[0], probeUsage)
	}

	addr := getenv("ADMIN_ADDR")
	if len(args) == 2 {
		addr = args[1]
	}

	if addr == "" {
		return fmt.Errorf("%s: ADMIN_ADDR is not set and no address was given", name)
	}

	url, err := probeURL(addr, path)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}

	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}

	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		var why [256]byte
		n, _ := resp.Body.Read(why[:])
		return fmt.Errorf("%s: %s: %s", name, resp.Status, strings.TrimSpace(string(why[:n])))
	}

	return nil
}

// probeURL is path on a listen address, reached through
// loopback when it listens on every interface.
func probeURL(addr, path string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("address %q: %w", addr, err)
	}

	switch host {
	case "", "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}

	return "http://" + net.JoinHostPort(host, port) + path, nil
}
