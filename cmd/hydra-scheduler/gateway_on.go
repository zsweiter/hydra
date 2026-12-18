//go:build http

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/zsweiter/hydra/bridge"
	httpgateway "github.com/zsweiter/hydra/gateway/http"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

const gatewayBuilt = true

// startGateway serves the HTTP gateway on GATEWAY_ADDR: REST and
// CloudEvents definitions, through the bridge as if published on
// the broker. Stop it before the scheduler stops.
func startGateway(ctx context.Context, cfg config, b *bridge.Bridge, store storage.ScheduleStore, log logger.Logger) (*gatewayServer, error) {
	g := cfg.gateway
	opts := []httpgateway.Option{httpgateway.WithLogger(log), httpgateway.WithBasePath(g.basePath)}
	if g.insecure {
		opts = append(opts, httpgateway.WithInsecure())
		log.Warn("gateway without authentication (GATEWAY_INSECURE=1): every caller has every permission", logger.Fields{"event": "gateway_insecure"})
	} else {
		ac, err := httpgateway.LoadAuthConfig(g.authFile)
		if err != nil {
			return nil, fmt.Errorf("GATEWAY_AUTH_FILE: %w", err)
		}
		auth, err := httpgateway.NewAuthenticator(*ac)
		if err != nil {
			return nil, fmt.Errorf("GATEWAY_AUTH_FILE: %w", err)
		}
		opts = append(opts, httpgateway.WithAuthenticator(auth))
	}

	backend := httpgateway.FromBridge(b, store, httpgateway.BridgeConfig{
		Source:   g.source,
		Subjects: g.subjects,
		Ingest:   bridge.IngestConfig{Workers: cfg.broker.workers, Batch: cfg.broker.batch},
	})

	gw, err := httpgateway.New(backend, opts...)
	if err != nil {
		backend.Close()
		return nil, err
	}

	srv := &http.Server{
		Addr:              g.addr,
		Handler:           gw,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       2 * time.Minute,
		BaseContext:       func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}

	// HTTP/1.1 and HTTP/2 on the same port: over TLS the client
	// picks one when connecting (ALPN); without TLS, HTTP/2 only
	// for a client that speaks it from the start (h2c).
	srv.Protocols = new(http.Protocols)
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetHTTP2(true)
	srv.Protocols.SetUnencryptedHTTP2(true)

	if g.clientCA != "" {
		pem, err := os.ReadFile(g.clientCA)
		if err != nil {
			backend.Close()
			return nil, fmt.Errorf("GATEWAY_TLS_CLIENT_CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			backend.Close()
			return nil, errors.New("GATEWAY_TLS_CLIENT_CA: no PEM certificate")
		}
		// Other methods still apply: a certificate is optional,
		// but verified when given (verify_and_map).
		srv.TLSConfig = &tls.Config{ClientCAs: pool, ClientAuth: tls.VerifyClientCertIfGiven, MinVersion: tls.VersionTLS12}
	}

	ln, err := net.Listen("tcp", g.addr)
	if err != nil {
		backend.Close()
		return nil, fmt.Errorf("GATEWAY_ADDR: %w", err)
	}

	failed := make(chan error, 1)
	go func() {
		var err error
		if g.tlsCert != "" {
			err = srv.ServeTLS(ln, g.tlsCert, g.tlsKey)
		} else {
			err = srv.Serve(ln)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			failed <- fmt.Errorf("gateway: %w", err)
		}
	}()

	log.Info("gateway listening", logger.Fields{
		"addr": ln.Addr().String(), "tls": g.tlsCert != "", "capabilities": gw.Capabilities(), "subjects": g.subjects,
	})

	stop := func() {
		closing, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(closing); err != nil {
			log.Warn("gateway shutdown", logger.Fields{"error": err.Error()})
		}
		backend.Close()
	}

	return &gatewayServer{metrics: gw.Metrics().WriteMetrics, stop: stop, failed: failed}, nil
}
