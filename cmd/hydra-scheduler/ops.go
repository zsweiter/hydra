package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage"
)

// opsServer exposes health and Prometheus metrics on an
// internal admin port. It is off unless ADMIN_ADDR is set and
// accepts no input: it is for probes and scraping, not an API.
//
// Broker-side figures (consumer lag, redeliveries, stream
// rates) come from the broker's own monitoring (for NATS,
// prometheus-nats-exporter); these metrics cover what only
// hydra knows.
type opsServer struct {
	broker broker
	store  storage.ScheduleStore
	svc    *scheduling.Service
	bridge *bridge.Bridge
	// gateway writes the HTTP gateway's metrics (none when off).
	gateway func(io.Writer)
	// ingress is where definitions come from: broker or http.
	ingress string
}

func (o *opsServer) serve(ctx context.Context, addr string, log logger.Logger) {
	mux := http.NewServeMux()
	// Three probes, from least to most demanding (see probe.go):
	// alive, able to work, and working.
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /readyz", o.ready)
	mux.HandleFunc("GET /healthz", o.healthy)
	mux.HandleFunc("GET /metrics", o.metrics)

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			log.Warn("ops server shutdown", logger.Fields{"error": err.Error()})
		}
	}()

	log.Info("ops server listening", logger.Fields{"addr": addr})
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error(fmt.Errorf("ops server: %w", err))
	}
}

// ready reports whether the broker connection is up, every
// stream is being consumed (when definitions come from the
// broker) and the store answers.
func (o *opsServer) ready(w http.ResponseWriter, r *http.Request) {
	if msg := o.notReady(r.Context()); msg != "" {
		http.Error(w, msg, http.StatusServiceUnavailable)
		return
	}
	_, _ = fmt.Fprintln(w, "ok")
}

// healthy reports whether it is ready and its occurrences go
// out: no schedule has failed delivery stallAfter times in a
// row (hydra_schedules_stalled).
func (o *opsServer) healthy(w http.ResponseWriter, r *http.Request) {
	if msg := o.notReady(r.Context()); msg != "" {
		http.Error(w, msg, http.StatusServiceUnavailable)
		return
	}
	if n := o.svc.Stats().Stalled; n > 0 {
		http.Error(w, fmt.Sprintf("delivery failing: %d schedules stalled", n), http.StatusServiceUnavailable)
		return
	}
	_, _ = fmt.Fprintln(w, "ok")
}

// notReady returns why the scheduler cannot work, or "".
func (o *opsServer) notReady(ctx context.Context) string {
	if msg := o.broker.NotReady(); msg != "" {
		return msg
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := o.store.LoadSchedules(ctx, []string{"readyz"}); err != nil {
		return "store: " + err.Error()
	}
	return ""
}

func (o *opsServer) metrics(w http.ResponseWriter, _ *http.Request) {
	var b strings.Builder
	m := o.bridge.Metrics()
	st := o.svc.Stats()

	counter := func(name, help string, v int64) { writeCounter(&b, name, help, v) }
	gauge := func(name, help string, v float64) { writeGauge(&b, name, help, v) }

	counter("hydra_messages_ignored_total", "Messages without recurrence attributes, ignored.", m.MessagesIgnored.Load())
	// One metric with a result label: their sum is every
	// definition processed, and a ratio of any two is one query.
	fmt.Fprint(&b, "# HELP hydra_definitions_total Definitions processed, by result.\n# TYPE hydra_definitions_total counter\n")
	for _, r := range []struct {
		result string
		v      *atomic.Int64
	}{
		{"registered", &m.DefinitionsRegistered}, // created or replaced
		{"replaced", &m.DefinitionsReplaced},     // archived a previous revision
		{"duplicate", &m.DefinitionsDuplicate},   // identical to the stored one
		{"paused", &m.DefinitionsPaused},
		{"resumed", &m.DefinitionsResumed},
		{"cancelled", &m.DefinitionsCancelled},
		{"deleted", &m.DefinitionsDeleted},
		{"data_changed", &m.DataChanges},     // put, patch or rollback: a new revision
		{"stale", &m.DefinitionsStale},       // older than the stored change
		{"conflict", &m.DefinitionsConflict}, // create over a different live definition
		{"unknown", &m.DefinitionsUnknown},   // change of a schedule that does not exist
		{"invalid", &m.DefinitionsInvalid},   // breaks the contract
	} {
		fmt.Fprintf(&b, "hydra_definitions_total{result=%q} %d\n", r.result, r.v.Load())
	}

	counter("hydra_group_changes_total", "Changes of a whole group applied (pause, resume, cancel, delete).", m.GroupChanges.Load())
	counter("hydra_group_members_changed_total", "Schedules changed by changes of their group.", m.GroupMembersChanged.Load())
	counter("hydra_occurrences_published_total", "Occurrences published to the broker.", m.OccurrencesPublished.Load())
	counter("hydra_publish_errors_total", "Occurrences the broker did not accept (published again with backoff).", m.PublishErrors.Load())
	histogram(&b, "hydra_publish_delay_seconds", "How late occurrences were published compared to when they were due.", &m.PublishDelay)

	counter("hydra_occurrences_claimed_total", "Occurrences claimed by this instance.", st.Claimed)
	counter("hydra_claims_lost_total", "Claims another instance won first.", st.Lost)
	counter("hydra_deliveries_retried_total", "Deliveries retried after the broker did not accept them.", st.Retried)
	gauge("hydra_schedules_stalled", "Schedules whose delivery failed 10 times in a row.", float64(st.Stalled))
	gauge("hydra_schedules_loaded", "Schedules held in memory (due within the window).", float64(st.Loaded))
	gauge("hydra_catchup_backlog", "Catch-up schedules still replaying missed occurrences.", float64(st.Backlog))
	gauge("hydra_shards_owned", "Schedule shards owned by this instance.", float64(st.Shards))
	counter("hydra_schedules_rezoned_total", "Schedules whose stored next occurrence no longer matched their zone's rules (a tzdata update) and fired at the corrected one.", st.Rezoned)
	counter("hydra_history_purged_total", "History records deleted: ended, cancelled and archived schedules after HISTORY_TTL, and archived revisions beyond HISTORY_REVISIONS.", st.Purged)

	fmt.Fprintf(&b, "# HELP hydra_store_errors_total Failed store operations, retried: definitions not stored (consumer) or schedules not loaded, claimed or synced (scheduler).\n"+
		"# TYPE hydra_store_errors_total counter\n"+
		"hydra_store_errors_total{component=\"consumer\"} %d\nhydra_store_errors_total{component=\"scheduler\"} %d\n",
		m.StoreErrors.Load(), st.StoreErrors)

	o.broker.WriteMetrics(&b)
	if o.gateway != nil {
		o.gateway(&b)
	}

	fmt.Fprintf(&b, "# HELP hydra_build_info The running version.\n# TYPE hydra_build_info gauge\nhydra_build_info{version=%q,ingress=%q} 1\n", version, o.ingress)

	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = fmt.Fprint(w, b.String())
}

// writeCounter and writeGauge write one metric in the
// Prometheus text format.
func writeCounter(w io.Writer, name, help string, v int64) {
	_, _ = fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
}

func writeGauge(w io.Writer, name, help string, v float64) {
	_, _ = fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", name, help, name, name, v)
}

// histogram writes h in the Prometheus text format.
func histogram(b *strings.Builder, name, help string, h *bridge.Histogram) {
	buckets, count, sum := h.Snapshot()
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s histogram\n", name, help, name)

	for i, le := range bridge.DelayBuckets {
		fmt.Fprintf(b, "%s_bucket{le=\"%g\"} %d\n", name, le.Seconds(), buckets[i])
	}

	fmt.Fprintf(b, "%s_bucket{le=\"+Inf\"} %d\n%s_sum %g\n%s_count %d\n", name, count, name, sum.Seconds(), name, count)
}
