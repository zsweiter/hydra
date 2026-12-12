package main

import (
	"errors"
	"fmt"
	"io"
)

// Where definitions come from: one or the other, never both.
const (
	ingressBroker = "broker" // consumed from the broker (default)
	ingressHTTP   = "http"   // the HTTP gateway, GATEWAY_ADDR
)

// gatewayOnlyEnv are the gateway's settings besides GATEWAY_ADDR.
var gatewayOnlyEnv = []string{
	"GATEWAY_AUTH_FILE", "GATEWAY_INSECURE", "GATEWAY_TLS_CERT", "GATEWAY_TLS_KEY",
	"GATEWAY_TLS_CLIENT_CA", "GATEWAY_SUBJECTS", "GATEWAY_SOURCE", "GATEWAY_BASE_PATH",
}

// brokerConsumeEnv are the settings of consuming definitions
// from the broker, on every transport.
var brokerConsumeEnv = []string{"SCHEDULE_SOURCES", "SCHEDULE_GROUP", "SCHEDULE_START_FROM"}

// gatewayServer is a running gateway.
type gatewayServer struct {
	metrics func(io.Writer) // writes its metrics
	stop    func()          // stops taking requests, and waits for those under way
	failed  <-chan error    // the error it stopped serving with
}

// gatewayConfig configures the HTTP gateway (GATEWAY_*), in
// builds tagged http (the <version>-<store>-http images).
// GATEWAY_ADDR makes it the only way definitions come in: the
// broker then only publishes occurrences.
type gatewayConfig struct {
	addr     string   // GATEWAY_ADDR, e.g. :8080
	authFile string   // GATEWAY_AUTH_FILE: users, tokens, nkeys, operator (JSON, nats-server's field names)
	insecure bool     // GATEWAY_INSECURE=1: no authentication, every permission
	tlsCert  string   // GATEWAY_TLS_CERT and GATEWAY_TLS_KEY: serve HTTPS
	tlsKey   string   //
	clientCA string   // GATEWAY_TLS_CLIENT_CA: verify client certificates (verify_and_map)
	subjects []string // GATEWAY_SUBJECTS: definition subjects it writes to (default: SCHEDULE_PREFIX>)
	source   string   // GATEWAY_SOURCE: CloudEvents source of REST definitions
	basePath string   // GATEWAY_BASE_PATH: serve under a path, e.g. /hydra
}

func loadGatewayConfig() (gatewayConfig, error) {
	g := gatewayConfig{
		addr:     getenv("GATEWAY_ADDR"),
		authFile: getenv("GATEWAY_AUTH_FILE"),
		tlsCert:  getenv("GATEWAY_TLS_CERT"),
		tlsKey:   getenv("GATEWAY_TLS_KEY"),
		clientCA: getenv("GATEWAY_TLS_CLIENT_CA"),
		subjects: splitList(getenv("GATEWAY_SUBJECTS")),
		source:   getenv("GATEWAY_SOURCE"),
		basePath: getenv("GATEWAY_BASE_PATH"),
	}

	switch v := env("GATEWAY_INSECURE", "0"); v {
	case "0", "false":
	case "1", "true":
		g.insecure = true
	default:
		return g, fmt.Errorf("GATEWAY_INSECURE must be 1 or 0, got %q", v)
	}

	if g.addr == "" {
		for _, k := range gatewayOnlyEnv {
			if getenv(k) != "" && (k != "GATEWAY_INSECURE" || g.insecure) {
				return g, fmt.Errorf("%s is set but GATEWAY_ADDR is not: definitions come from the broker; set GATEWAY_ADDR to take them over HTTP instead", k)
			}
		}
		return g, nil
	}
	if !gatewayBuilt {
		return g, errors.New("GATEWAY_ADDR is set, but this build has no HTTP gateway: use the <version>-<store>-http image, or build with -tags http")
	}
	if g.authFile == "" && !g.insecure {
		return g, errors.New("GATEWAY_ADDR needs GATEWAY_AUTH_FILE, or GATEWAY_INSECURE=1 for trusted callers only")
	}
	if g.authFile != "" && g.insecure {
		return g, errors.New("GATEWAY_INSECURE=1 and GATEWAY_AUTH_FILE: choose one")
	}
	if (g.tlsCert == "") != (g.tlsKey == "") {
		return g, errors.New("GATEWAY_TLS_CERT and GATEWAY_TLS_KEY go together")
	}
	if g.clientCA != "" && g.tlsCert == "" {
		return g, errors.New("GATEWAY_TLS_CLIENT_CA needs GATEWAY_TLS_CERT and GATEWAY_TLS_KEY")
	}

	return g, nil
}
