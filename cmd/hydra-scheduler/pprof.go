//go:build pprof

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/zsweiter/hydra/pkg/logger"
)

// servePprof exposes Go's profiler on its own listener when
// PPROF_ADDR is set (e.g. 127.0.0.1:6060) in a binary
// built with the pprof tag (make ... EXTRA_TAGS=pprof), apart from the
// health and metrics port: profiles reveal internals and cost
// CPU, so they are opt-in and best bound to localhost or reached
// through a port-forward.
//
//	go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=30
func servePprof(ctx context.Context, addr string, log logger.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	log.Warn("profiler listening", logger.Fields{"addr": addr})
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error(fmt.Errorf("pprof server: %w", err))
	}
}
