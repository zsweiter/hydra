package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Transport is how definitions reach the scheduler.
//
// A hydra-scheduler takes them from one place only: over HTTP
// when it runs its gateway (a -http image with GATEWAY_ADDR),
// else from the broker. Given both endpoints, TransportAuto asks
// the gateway, so the same code works with either, and moving a
// scheduler from one to the other changes no producer.
type Transport uint8

const (
	// TransportAuto pings the gateway when Connect runs: HTTP if
	// it answers, else NATS. Given one endpoint, it is that one
	// (the gateway, pinged first).
	TransportAuto Transport = iota
	// TransportNATS publishes definitions on the broker, as the
	// NATS SDK does.
	TransportNATS
	// TransportHTTP sends them to the gateway.
	TransportHTTP
)

// String returns its name: auto, nats or http.
func (t Transport) String() string {
	switch t {
	case TransportAuto:
		return "auto"
	case TransportNATS:
		return "nats"
	case TransportHTTP:
		return "http"
	}
	return fmt.Sprintf("Transport(%d)", uint8(t))
}

// DefaultPingWait is how long TransportAuto pings a gateway that
// does not answer before it chooses NATS: a scheduler with its
// gateway may be starting.
const DefaultPingWait = 3 * time.Second

// pingEvery spaces the pings.
const pingEvery = 250 * time.Millisecond

// WithTransport sets the transport; TransportAuto by default.
func WithTransport(t Transport) Option {
	return func(c *Scheduler) error {
		if t > TransportHTTP {
			return fmt.Errorf("hydra client: unknown %s", t)
		}
		c.want = t
		return nil
	}
}

// WithNATS sets the broker's URL, as nats.Connect takes it
// (nats://n1:4222,nats://n2:4222).
func WithNATS(url string) Option {
	return func(c *Scheduler) error {
		if strings.TrimSpace(url) == "" {
			return errors.New("hydra client: empty NATS URL")
		}
		c.natsURL = url
		return nil
	}
}

// WithNATSConn uses a connection of yours to the broker, with its
// own credentials; Close leaves it open.
func WithNATSConn(nc *nats.Conn) Option {
	return func(c *Scheduler) error {
		if nc == nil {
			return errors.New("hydra client: nil NATS connection")
		}
		c.nc = nc
		return nil
	}
}

// WithNATSOptions adds options to the connection WithNATS opens:
// TLS (nats.RootCAs, nats.ClientCert), a name, reconnects...
func WithNATSOptions(opts ...nats.Option) Option {
	return func(c *Scheduler) error {
		c.natsOpts = append(c.natsOpts, opts...)
		return nil
	}
}

// WithPrefix sets the prefix of the subjects definitions are
// published on, the scheduler's SCHEDULE_PREFIX; "schedule." by
// default.
func WithPrefix(prefix string) Option {
	return func(c *Scheduler) error {
		if !strings.HasSuffix(prefix, ".") || strings.HasPrefix(prefix, ".") || strings.ContainsAny(prefix, "*> ") {
			return fmt.Errorf("hydra client: prefix %q: want literal subject tokens, each ending in a dot (\"schedule.\")", prefix)
		}
		c.prefix = prefix
		return nil
	}
}

// WithSource sets the CloudEvents source of the definitions
// published on NATS, for tracing who made a change; a schedule's
// own Source wins. "hydra.producer" by default. (The gateway sets
// its own, GATEWAY_SOURCE.)
func WithSource(source string) Option {
	return func(c *Scheduler) error {
		if source == "" {
			return errors.New("hydra client: empty source")
		}
		c.source = source
		return nil
	}
}

// WithPingWait sets how long TransportAuto pings the gateway
// before choosing NATS; DefaultPingWait by default. 0 pings once.
func WithPingWait(d time.Duration) Option {
	return func(c *Scheduler) error {
		if d < 0 {
			return errors.New("hydra client: negative ping wait")
		}
		c.pingWait = d
		return nil
	}
}

// Transport returns the transport in use.
func (c *Scheduler) Transport() Transport { return c.transport }

// Close closes the connection to the broker it opened, after
// flushing what is buffered, and the idle connections of its
// default HTTP client (not those of WithHTTPClient's).
func (c *Scheduler) Close() error {
	if c.ownHC {
		c.hc.CloseIdleConnections()
	}
	if c.nc == nil || !c.ownConn {
		return nil
	}

	return c.nc.Drain()
}

// bootstrap picks the transport and connects.
func (c *Scheduler) bootstrap(ctx context.Context) error {
	hasGateway, hasNATS := c.base != "", c.natsURL != "" || c.nc != nil

	switch c.want {
	case TransportHTTP:
		if !hasGateway {
			return errors.New("hydra client: TransportHTTP needs WithGateway")
		}
		c.transport = TransportHTTP
		return nil

	case TransportNATS:
		if !hasNATS {
			return errors.New("hydra client: TransportNATS needs WithNATS or WithNATSConn")
		}
		return c.connectNATS()
	}

	switch {
	case !hasGateway && !hasNATS:
		return errors.New("hydra client: no endpoint: set WithGateway, WithNATS or both")
	case !hasGateway:
		return c.connectNATS()
	}

	err := c.ping(ctx)
	if err == nil {
		c.transport = TransportHTTP
		return nil
	}
	if !hasNATS || ctx.Err() != nil {
		return fmt.Errorf("hydra client: the gateway at %s does not answer: %w", c.base, err)
	}

	// No gateway: the scheduler takes definitions from the broker.
	return c.connectNATS()
}

// ping asks the gateway for pong until it answers or pingWait
// ends.
func (c *Scheduler) ping(ctx context.Context) error {
	deadline := time.Now().Add(c.pingWait)
	for {
		err := c.pingOnce(ctx)
		if err == nil || ctx.Err() != nil || time.Now().Add(pingEvery).After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(pingEvery):
		}
	}
}

func (c *Scheduler) pingOnce(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/v1/ping", nil)
	if err != nil {
		return err
	}

	if c.userAgent != "" {
		r.Header.Set("User-Agent", c.userAgent)
	}

	resp, err := c.hc.Do(r)
	if err != nil {
		return err
	}

	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64))
	// Anything else answering there is not a gateway.
	if resp.StatusCode != http.StatusOK || string(body) != "pong" {
		return fmt.Errorf("GET /v1/ping = %d %q, want 200 pong", resp.StatusCode, body)
	}
	return nil
}

// connectNATS connects to the broker, unless given a connection.
func (c *Scheduler) connectNATS() error {
	if c.nc == nil {
		opts := []nats.Option{nats.Name(c.userAgent), nats.MaxReconnects(-1)}
		if c.natsAuth != nil {
			opts = append(opts, c.natsAuth)
		}

		nc, err := nats.Connect(c.natsURL, append(opts, c.natsOpts...)...)
		if err != nil {
			return fmt.Errorf("hydra client: connect to nats: %w", err)
		}

		c.nc, c.ownConn = nc, true
	}

	js, err := jetstream.New(c.nc)
	if err != nil {
		_ = c.Close() // the jetstream error is the one to report
		return fmt.Errorf("hydra client: jetstream: %w", err)
	}

	c.publish = func(ctx context.Context, m *nats.Msg) error {
		_, err := js.PublishMsg(ctx, m)
		return err
	}

	c.transport = TransportNATS
	return nil
}
