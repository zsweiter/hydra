// Package natsbroker connects a hydra bridge to NATS
// JetStream: it consumes recurrence definitions from one or
// more streams and publishes occurrences back.
package natsbroker

import (
	"context"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/pkg/logger"
)

// Handler processes inbound messages: a *bridge.Bridge.
type Handler interface {
	Handle(ctx context.Context, msgs []bridge.Message) []bridge.Result
	Key(msg bridge.Message) string
}

// Config selects what the scheduler consumes.
type Config struct {
	// Streams are the JetStream streams to consume. At least
	// one is required.
	Streams []string

	// Subjects filters the streams: each stream is consumed
	// through the filters that overlap its subjects. Empty
	// means every subject.
	Subjects []string

	// Consumer is the durable consumer name, the same on every
	// stream. Default "hydra-scheduler".
	Consumer string

	// DeliverAll makes a newly created consumer start from the
	// beginning of its stream instead of new messages only.
	// It has no effect once the consumer exists.
	DeliverAll bool

	// AckWait bounds how long a definition may take to be
	// stored before it is redelivered. Default 30s.
	AckWait time.Duration

	// RetryDelay is how long a definition that failed to be
	// stored waits before redelivery. Default 5s.
	RetryDelay time.Duration

	// Workers is how many batches are processed at once, at
	// most, and Batch how many messages a batch holds at most.
	// Messages of one schedule always go to the same worker, so
	// its changes apply in order. A worker takes whatever is
	// waiting: one message when idle, a full batch under load.
	// Workers start with the first message for them and stop
	// after IdleTimeout without any. Defaults 16, 256 and 30s.
	Workers     int
	Batch       int
	IdleTimeout time.Duration

	// CheckInterval is how often each consumer is checked to
	// still exist; one deleted (with its stream, or by hand) is
	// created again. Default 10s.
	CheckInterval time.Duration

	// DrainTimeout is how long the messages already received
	// when ctx ends may still take to be processed and
	// acknowledged; past it, the rest are redelivered. Default
	// 5s.
	DrainTimeout time.Duration

	// BarrierTimeout bounds how long a message the handler
	// reports as a barrier (see Barrierer) waits for those
	// published before it to be processed; past it, it applies
	// anyway. Default 10s, at most half of AckWait.
	BarrierTimeout time.Duration

	// Health, if set, reports the streams not being consumed
	// and how often consumers were recreated.
	Health *Health

	Logger logger.Logger
}

func (c *Config) defaults() {
	if c.Consumer == "" {
		c.Consumer = "hydra-scheduler"
	}
	if c.AckWait <= 0 {
		c.AckWait = 30 * time.Second
	}
	if c.RetryDelay <= 0 {
		c.RetryDelay = 5 * time.Second
	}
	if c.Workers <= 0 {
		c.Workers = 16
	}
	if c.Batch <= 0 {
		c.Batch = 256
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 30 * time.Second
	}
	if c.CheckInterval <= 0 {
		c.CheckInterval = 10 * time.Second
	}
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = 5 * time.Second
	}
	if c.BarrierTimeout <= 0 {
		c.BarrierTimeout = 10 * time.Second
	}

	c.BarrierTimeout = min(c.BarrierTimeout, c.AckWait/2)
	if c.Logger == nil {
		c.Logger = logger.DefaultLogger
	}
}
