package httpgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zsweiter/hydra/pkg/logger"
)

// Defaults.
const (
	// DefaultMaxBody is the largest request body read, in
	// bytes: a 1 MiB payload (NATS' default max_payload) as
	// base64 in JSON, with room for the rest.
	DefaultMaxBody = 2 << 20

	// DefaultListLimit and MaxListLimit bound a page of a list.
	DefaultListLimit = 100
	MaxListLimit     = 1000

	// MaxBatch is the most events one request ingests.
	MaxBatch = 1000
)

// Option configures a Gateway.
type Option func(*Gateway)

// WithAuthenticator sets how requests authenticate (see
// NewAuthenticator for NATS' methods, AuthFunc for your own).
func WithAuthenticator(a Authenticator) Option {
	return func(g *Gateway) { g.auth = a }
}

// WithInsecure serves requests without authentication, with
// every permission: for a gateway reachable only by trusted
// callers (a sidecar, tests). New refuses a gateway with
// neither an Authenticator nor this.
func WithInsecure() Option {
	return func(g *Gateway) { g.insecure = true }
}

// WithBasePath serves the routes under path (e.g. "/hydra"),
// to mount the gateway in a larger server.
func WithBasePath(path string) Option {
	return func(g *Gateway) { g.base = strings.TrimRight(path, "/") }
}

// WithLogger sets the logger.
func WithLogger(l logger.Logger) Option {
	return func(g *Gateway) { g.log = l }
}

// WithMaxBody sets the largest request body read, in bytes.
func WithMaxBody(n int64) Option {
	return func(g *Gateway) { g.maxBody = n }
}

// WithDefinitionPrefix sets the prefix of the subject whose
// publish permission allows changing the schedules of a queue
// (default "schedule.", as hydra-scheduler's definitions). A
// backend taking events uses its own (Events.DefinitionSubject).
func WithDefinitionPrefix(prefix string) Option {
	return func(g *Gateway) { g.defPrefix = prefix }
}

// Gateway serves a backend over HTTP. It is an http.Handler.
type Gateway struct {
	backend   any
	auth      Authenticator
	insecure  bool
	base      string
	log       logger.Logger
	maxBody   int64
	defPrefix string
	mux       *http.ServeMux
	caps      []string
	patterns  []string // registered, for the OpenAPI test
	metrics   *Metrics
	now       func() time.Time
}

// New returns a Gateway serving the routes of what backend can
// do (see Capabilities). It fails without WithAuthenticator or
// WithInsecure, and for a backend with no capability.
func New(backend any, opts ...Option) (*Gateway, error) {
	g := &Gateway{
		backend:   backend,
		log:       logger.DefaultLogger,
		maxBody:   DefaultMaxBody,
		defPrefix: "schedule.",
		mux:       http.NewServeMux(),
		metrics:   newMetrics(),
		now:       time.Now,
	}

	for _, opt := range opts {
		opt(g)
	}

	if g.auth == nil && !g.insecure {
		return nil, errors.New("httpgateway: no authenticator: set WithAuthenticator, or WithInsecure for trusted callers only")
	}

	g.routes()
	if len(g.caps) == 0 {
		return nil, fmt.Errorf("httpgateway: %T implements no capability", backend)
	}

	if err := g.openAPIRoute(); err != nil {
		return nil, err
	}

	// Served by ServeHTTP before authentication; in the mux too,
	// so it routes like the others.
	g.patterns = append(g.patterns, "GET "+pingPath)
	g.mux.HandleFunc("GET "+pingPath, servePing)
	return g, nil
}

// pingPath answers pong to anyone: a gateway takes definitions
// here.
const pingPath = "/v1/ping"

func servePing(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = io.WriteString(w, "pong")
}

// Metrics returns the gateway's counters.
func (g *Gateway) Metrics() *Metrics {
	return g.metrics
}

// Capabilities returns the names of the capabilities served.
func (g *Gateway) Capabilities() []string {
	return slices.Clone(g.caps)
}

type ctxKey struct{}

// call is one request as handlers see it.
type call struct {
	w    http.ResponseWriter
	r    *http.Request
	body []byte
	id   *Identity
}

func (g *Gateway) handle(pattern string, h func(*call) error) {
	g.patterns = append(g.patterns, pattern)
	g.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		c := r.Context().Value(ctxKey{}).(*call)
		c.w, c.r = w, r
		if err := h(c); err != nil {
			g.fail(c, err)
		}
	})
}

// ServeHTTP authenticates the request, then serves it.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := g.now()
	rec := &recorder{ResponseWriter: w, status: http.StatusOK}

	path, ok := strings.CutPrefix(r.URL.Path, g.base)
	if !ok || !strings.HasPrefix(path, "/v1/") {
		http.NotFound(rec, r)
		g.metrics.observe("unmatched", rec.status, g.now().Sub(start))
		return
	}

	// The ping needs no credentials: it only says a gateway is
	// here, so a client picks HTTP over the broker (see
	// gateway/client).
	if path == pingPath {
		servePing(rec, r)
		g.metrics.observe("GET "+pingPath, rec.status, g.now().Sub(start))
		return
	}

	c := &call{w: rec, r: r}
	body, err := io.ReadAll(http.MaxBytesReader(rec, r.Body, g.maxBody))
	if err != nil {
		if _, tooBig := errors.AsType[*http.MaxBytesError](err); tooBig {
			err = invalid("body", fmt.Errorf("over %d bytes", g.maxBody))
		} else {
			err = invalid("body", err)
		}
		g.fail(c, err)
		g.metrics.observe("unmatched", rec.status, g.now().Sub(start))
		return
	}
	c.body = body

	if g.insecure && g.auth == nil {
		c.id = &Identity{Name: "anonymous"}
	} else {
		c.id, err = g.auth.Authenticate(r, body)
		if err == nil && c.id == nil {
			err = ErrUnauthorized
		}
		if err != nil {
			g.log.Warn("gateway request not authenticated", logger.Fields{"path": r.URL.Path, "method": r.Method, "remote": r.RemoteAddr, "reason": err.Error()})
			if !errors.Is(err, ErrUnauthorized) {
				err = fmt.Errorf("%w: %w", ErrUnauthorized, err)
			}
			rec.Header().Set("WWW-Authenticate", `Bearer realm="hydra"`)
			g.fail(c, err)
			g.metrics.observe("unauthenticated", rec.status, g.now().Sub(start))
			return
		}
	}

	r2 := r.Clone(context.WithValue(r.Context(), ctxKey{}, c))
	r2.URL.Path = path
	// Keep the escaped form, so an id with an escaped slash
	// (%2F) stays one path segment.
	r2.URL.RawPath = ""
	if raw, ok := strings.CutPrefix(r.URL.RawPath, g.base); ok && r.URL.RawPath != "" {
		r2.URL.RawPath = raw
	}

	r2.Body = io.NopCloser(bytes.NewReader(body))
	_, pattern := g.mux.Handler(r2)
	g.mux.ServeHTTP(rec, r2)
	if pattern == "" {
		pattern = "unmatched"
	}

	g.metrics.observe(pattern, rec.status, g.now().Sub(start))
}

// recorder keeps the status written.
type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

// fail answers err.
func (g *Gateway) fail(c *call, err error) {
	status, body := errorJSON(err)
	switch {
	case status >= 500:
		g.log.Error(fmt.Errorf("gateway %s %s: %w", c.r.Method, c.r.URL.Path, err))
		if status == http.StatusServiceUnavailable {
			c.w.Header().Set("Retry-After", "1")
		}
	case status == http.StatusForbidden:
		g.log.Warn("gateway request forbidden", logger.Fields{"path": c.r.URL.Path, "method": c.r.Method, "user": identityName(c.id), "reason": err.Error()})
	}

	writeJSON(c.w, status, body)
}

func identityName(id *Identity) string {
	if id == nil {
		return ""
	}

	return id.Name
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// allow fails unless the caller may publish on subject.
func (c *call) allow(subject string) error {
	if !c.id.CanPublish(subject) {
		return fmt.Errorf("%w: %s may not publish on %s", ErrForbidden, identityName(c.id), subject)
	}
	return nil
}

func (c *call) request() Request {
	return Request{Identity: c.id, TraceParent: c.r.Header.Get("traceparent"), TraceState: c.r.Header.Get("tracestate")}
}

// decode reads the JSON body into v, rejecting unknown fields.
func (c *call) decode(v any) error {
	dec := json.NewDecoder(bytes.NewReader(c.body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return invalid("body", err)
	}

	if dec.More() {
		return invalid("body", errors.New("one JSON value expected"))
	}
	return nil
}

// listQuery reads the paging and filters of a list.
func (c *call) listQuery() (ListQuery, error) {
	q := c.r.URL.Query()
	lq := ListQuery{Group: q.Get("group"), After: q.Get("after"), Statuses: q["status"]}
	limit, err := limitOf(q.Get("limit"))
	lq.Limit = limit
	return lq, err
}

func limitOf(v string) (int, error) {
	if v == "" {
		return DefaultListLimit, nil
	}

	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > MaxListLimit {
		return 0, invalid("limit", fmt.Errorf("must be 1 to %d", MaxListLimit))
	}
	return n, nil
}

// outcome answers a write: 201 for a new schedule, 200 else.
func (c *call) outcome(o Outcome) error {
	status := http.StatusOK
	if o.Effect == EffectRegistered && o.Revision == 1 {
		status = http.StatusCreated
	}

	writeJSON(c.w, status, o)
	return nil
}
