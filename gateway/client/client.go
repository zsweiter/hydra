package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

// Signature headers of NKey and JWT users (see docs/GATEWAY.md).
const (
	HeaderNkey      = "Hydra-Nkey"
	HeaderJWT       = "Hydra-JWT"
	HeaderDate      = "Hydra-Date"
	HeaderSignature = "Hydra-Signature"
)

// maxResponse bounds a response body read: the largest page of a
// list stays well under it.
const maxResponse = 64 << 20

// idleConns is how many connections to the gateway the default
// HTTP client keeps open between calls: as many concurrent calls
// as this reuse one each. http.DefaultClient keeps 2, so more
// concurrent callers than that open a connection per call.
const idleConns = 64

// Scheduler is a hydra scheduler, reached through its HTTP
// gateway (an embedded queue served as a microservice, or
// hydra-scheduler's -http images) or through the broker
// (hydra-scheduler's other images): see Transport. It is safe for
// concurrent use.
type Scheduler struct {
	transport Transport // the one in use, after Connect

	// HTTP.
	base      string // scheme://host[/base path], without a trailing slash
	hc        *http.Client
	ownHC     bool // the default client: Close closes its idle connections
	auth      func(*http.Request, []byte) error
	userAgent string
	now       func() time.Time

	// NATS.
	natsURL  string
	nc       *nats.Conn
	ownConn  bool // Close closes nc
	natsAuth nats.Option
	natsOpts []nats.Option
	prefix   string
	source   string
	publish  func(ctx context.Context, m *nats.Msg) error

	// Connect.
	want     Transport
	pingWait time.Duration
}

// Option configures a Scheduler.
type Option func(*Scheduler) error

// Connect returns the scheduler at the endpoints the options
// give: its gateway (WithGateway), its broker (WithNATS,
// WithNATSConn) or both. With both and TransportAuto, the
// default, it pings the gateway to choose: see Transport. Close
// it when done.
func Connect(ctx context.Context, opts ...Option) (*Scheduler, error) {
	c := &Scheduler{
		userAgent: "hydra-client",
		now:       time.Now,
		prefix:    "schedule.",
		source:    "hydra.producer",
		pingWait:  DefaultPingWait,
	}

	for _, opt := range opts {
		if err := opt(c); err != nil {
			return nil, err
		}
	}

	if c.hc == nil {
		c.hc, c.ownHC = newHTTPClient(), true
	}

	if err := c.bootstrap(ctx); err != nil {
		return nil, err
	}

	return c, nil
}

// WithGateway sets the URL of the scheduler's HTTP gateway, its
// base path included (https://hydra:9000, http://10.0.0.5/hydra).
func WithGateway(baseURL string) Option {
	return func(c *Scheduler) error {
		u, err := url.Parse(baseURL)
		if err != nil {
			return fmt.Errorf("hydra client: gateway URL: %w", err)
		}
		if u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
			return fmt.Errorf("hydra client: gateway URL %q: want http(s)://host[:port][/path]", baseURL)
		}
		if u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("hydra client: gateway URL %q: no query or fragment", baseURL)
		}
		c.base = strings.TrimSuffix(u.String(), "/")
		return nil
	}
}

// newHTTPClient is the default HTTP client: http.DefaultTransport's
// settings (proxy from the environment, HTTP/2 over TLS when the
// gateway offers it, HTTP/1.1 otherwise) with idleConns
// connections kept open.
func newHTTPClient() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = idleConns
	t.MaxIdleConnsPerHost = idleConns
	return &http.Client{Transport: t}
}

// WithHTTPClient sets the HTTP client: timeouts, proxies, and a
// client certificate for gateways that map them to users
// (verify_and_map). Without it, the client keeps up to 64
// connections to the gateway open between calls, and speaks
// HTTP/2 over TLS when the gateway offers it, HTTP/1.1 otherwise.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Scheduler) error {
		if hc == nil {
			return errors.New("hydra client: nil HTTP client")
		}
		c.hc = hc
		return nil
	}
}

// WithUserAgent sets the User-Agent.
func WithUserAgent(ua string) Option {
	return func(c *Scheduler) error { c.userAgent = ua; return nil }
}

// The credentials below authenticate on both transports: the
// gateway takes a NATS client's own (see docs/GATEWAY.md). The
// last one given is used. A connection of WithNATSConn keeps its
// own.

// WithToken authenticates with a NATS token.
func WithToken(token string) Option {
	return func(c *Scheduler) error {
		c.auth = func(r *http.Request, _ []byte) error {
			r.Header.Set("Authorization", "Bearer "+token)
			return nil
		}
		c.natsAuth = nats.Token(token)
		return nil
	}
}

// WithBasicAuth authenticates with a NATS user and password.
func WithBasicAuth(user, password string) Option {
	return func(c *Scheduler) error {
		c.auth = func(r *http.Request, _ []byte) error {
			r.SetBasicAuth(user, password)
			return nil
		}
		c.natsAuth = nats.UserInfo(user, password)
		return nil
	}
}

// WithNKey authenticates as the NKey user whose seed (SU...) is
// given, raw or in a decorated file, as nk generates it: requests
// to the gateway are signed.
func WithNKey(seed []byte) Option {
	return func(c *Scheduler) error {
		kp, err := nkeys.ParseDecoratedNKey(seed)
		if err != nil {
			return fmt.Errorf("hydra client: nkey seed: %w", err)
		}
		return WithKeyPair(kp, "")(c)
	}
}

// WithKeyPair authenticates with a user key pair, and the user
// JWT when not empty (decentralized auth), else as an NKey user.
func WithKeyPair(kp nkeys.KeyPair, userJWT string) Option {
	return func(c *Scheduler) error {
		if kp == nil {
			return errors.New("hydra client: nil key pair")
		}
		pub, err := kp.PublicKey()
		if err != nil {
			return fmt.Errorf("hydra client: key pair: %w", err)
		}
		if !nkeys.IsValidPublicUserKey(pub) {
			return fmt.Errorf("hydra client: %s is not a user key", pub)
		}
		c.auth = func(r *http.Request, body []byte) error {
			return sign(r, body, kp, pub, userJWT, c.now())
		}
		if userJWT != "" {
			c.natsAuth = nats.UserJWT(func() (string, error) { return userJWT, nil }, kp.Sign)
		} else {
			c.natsAuth = nats.Nkey(pub, kp.Sign)
		}
		return nil
	}
}

// WithCreds authenticates as the user of a NATS credentials
// file's contents (the user JWT and its seed), as nsc writes it.
func WithCreds(creds []byte) Option {
	return func(c *Scheduler) error {
		tok, err := nkeys.ParseDecoratedJWT(creds)
		if err != nil {
			return fmt.Errorf("hydra client: creds: %w", err)
		}
		if tok = strings.TrimSpace(tok); tok == "" {
			return errors.New("hydra client: creds: no user JWT")
		}

		kp, err := nkeys.ParseDecoratedUserNKey(creds)
		if err != nil {
			return fmt.Errorf("hydra client: creds: %w", err)
		}

		return WithKeyPair(kp, tok)(c)
	}
}

// WithCredsFile is WithCreds with the file at path.
func WithCredsFile(path string) Option {
	return func(c *Scheduler) error {
		creds, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("hydra client: creds: %w", err)
		}

		return WithCreds(creds)(c)
	}
}

// signingPayload is what a request's signature covers:
// METHOD \n HOST \n REQUEST-URI \n DATE \n hex(sha256(body)).
func signingPayload(method, host, requestURI, date string, body []byte) []byte {
	sum := sha256.Sum256(body)
	return []byte(method + "\n" + host + "\n" + requestURI + "\n" + date + "\n" + hex.EncodeToString(sum[:]))
}

func sign(r *http.Request, body []byte, kp nkeys.KeyPair, pub, userJWT string, now time.Time) error {
	// The gateway checks the Host it receives: send the one signed.
	if r.Host == "" {
		r.Host = r.URL.Host
	}

	date := now.UTC().Format(time.RFC3339)
	sig, err := kp.Sign(signingPayload(r.Method, r.Host, r.URL.RequestURI(), date, body))
	if err != nil {
		return fmt.Errorf("hydra client: sign: %w", err)
	}

	if userJWT != "" {
		r.Header.Set(HeaderJWT, userJWT)
	} else {
		r.Header.Set(HeaderNkey, pub)
	}

	r.Header.Set(HeaderDate, date)
	r.Header.Set(HeaderSignature, base64.RawURLEncoding.EncodeToString(sig))
	return nil
}

type traceKey struct{}

// WithTrace returns a context whose requests carry a W3C trace
// context (traceparent, tracestate): the changes they make record
// its trace id, and occurrences inherit it.
func WithTrace(ctx context.Context, traceparent, tracestate string) context.Context {
	return context.WithValue(ctx, traceKey{}, [2]string{traceparent, tracestate})
}

// request is one call.
type request struct {
	method      string
	path        []string // segments after the base URL, escaped here
	query       url.Values
	body        []byte
	contentType string
	header      http.Header
}

// do sends req and decodes a JSON answer into out (when not
// nil), returning the status.
func (c *Scheduler) do(ctx context.Context, req request, out any) (int, error) {
	var p strings.Builder
	p.WriteString(c.base)
	for _, seg := range req.path {
		p.WriteByte('/')
		p.WriteString(url.PathEscape(seg))
	}

	if len(req.query) > 0 {
		p.WriteByte('?')
		p.WriteString(req.query.Encode())
	}

	r, err := http.NewRequestWithContext(ctx, req.method, p.String(), bytes.NewReader(req.body))
	if err != nil {
		return 0, fmt.Errorf("hydra client: %w", err)
	}

	if req.body == nil {
		r.Body, r.ContentLength = http.NoBody, 0
	}

	maps.Copy(r.Header, req.header)

	if req.contentType != "" {
		r.Header.Set("Content-Type", req.contentType)
	}

	r.Header.Set("Accept", "application/json")
	if c.userAgent != "" {
		r.Header.Set("User-Agent", c.userAgent)
	}

	if t, ok := ctx.Value(traceKey{}).([2]string); ok {
		if t[0] != "" {
			r.Header.Set("traceparent", t[0])
		}
		if t[1] != "" {
			r.Header.Set("tracestate", t[1])
		}
	}

	if c.auth != nil {
		if err := c.auth(r, req.body); err != nil {
			return 0, err
		}
	}

	resp, err := c.hc.Do(r)
	if err != nil {
		return 0, fmt.Errorf("hydra client: %s %s: %w", req.method, r.URL.Path, err)
	}

	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse))
	if err != nil {
		return resp.StatusCode, fmt.Errorf("hydra client: %s %s: read answer: %w", req.method, r.URL.Path, err)
	}

	if resp.StatusCode >= 400 {
		return resp.StatusCode, errorOf(resp, body)
	}

	if out == nil || resp.StatusCode == http.StatusNoContent {
		return resp.StatusCode, nil
	}

	if raw, ok := out.(*[]byte); ok {
		*raw = body
		return resp.StatusCode, nil
	}

	if err := json.Unmarshal(body, out); err != nil {
		return resp.StatusCode, fmt.Errorf("hydra client: %s %s: decode answer: %w", req.method, r.URL.Path, err)
	}

	return resp.StatusCode, nil
}

// errorOf reads the gateway's error answer: its JSON body, or
// for answers not from it (a proxy, a route not served), its
// status.
func errorOf(resp *http.Response, body []byte) *Error {
	e := &Error{Status: resp.StatusCode}
	var b struct {
		Error string `json:"error"`
		Code  string `json:"code"`
		Field string `json:"field"`
	}

	if mt, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type")); mt == "application/json" && json.Unmarshal(body, &b) == nil && b.Code != "" {
		e.Code, e.Message, e.Field = b.Code, b.Error, b.Field
	} else {
		e.Code = statusCodes[resp.StatusCode]
		if e.Code == "" {
			e.Code = "internal"
		}
		e.Message = strings.TrimSpace(string(body))
		if len(e.Message) > 200 {
			e.Message = e.Message[:200]
		}
	}

	if s, err := strconv.ParseInt(resp.Header.Get("Retry-After"), 10, 64); err == nil && s >= 0 {
		// Bounded: seconds past what a Duration holds would wrap.
		e.RetryAfter = time.Duration(min(s, int64(math.MaxInt64/time.Second))) * time.Second
	} else if t, err := http.ParseTime(resp.Header.Get("Retry-After")); err == nil {
		e.RetryAfter = max(time.Until(t), 0)
	}
	return e
}

// Capabilities returns what the gateway serves: schedules,
// schedule_data, groups, jobs, dead_letters, events. Over NATS,
// ErrUnsupported.
func (c *Scheduler) Capabilities(ctx context.Context) ([]string, error) {
	if c.transport == TransportNATS {
		return nil, unsupported("Capabilities")
	}

	var out struct {
		Capabilities []string `json:"capabilities"`
	}

	_, err := c.do(ctx, request{method: "GET", path: []string{"v1", "capabilities"}}, &out)
	return out.Capabilities, err
}

// OpenAPI returns the gateway's OpenAPI 3.1 description, trimmed
// to what it serves. Over NATS, ErrUnsupported.
func (c *Scheduler) OpenAPI(ctx context.Context) ([]byte, error) {
	if c.transport == TransportNATS {
		return nil, unsupported("OpenAPI")
	}

	var out []byte
	_, err := c.do(ctx, request{method: "GET", path: []string{"v1", "openapi.json"}}, &out)
	return out, err
}
