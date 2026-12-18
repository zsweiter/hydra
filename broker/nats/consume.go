package natsbroker

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/pkg/logger"
)

// Consume feeds the messages of the configured streams to h
// until ctx is cancelled. It waits for the streams to exist,
// since stream ownership belongs to the application.
//
// Messages are acknowledged once h has processed them (a
// definition is then durable), terminated when h discards them,
// and redelivered after RetryDelay when h asks to retry.
//
// When ctx ends, no new message is taken, and those already
// received are still processed for up to DrainTimeout.
//
// Messages of one key apply in order, and messages of different
// keys in parallel. A message h reports as a barrier (see
// Barrierer) applies after every message published before it in
// its stream was processed, by this instance or another, or
// after BarrierTimeout.
func Consume(ctx context.Context, js jetstream.JetStream, cfg Config, h Handler) error {
	cfg.defaults()
	if len(cfg.Streams) == 0 {
		return errors.New("natsbroker: no stream to consume")
	}

	// Workers process with a context of their own: once ctx
	// ends, the messages already received are processed and
	// acknowledged for up to DrainTimeout, instead of failing
	// at once and being redelivered.
	work, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()

	// One slot per worker, chosen by schedule key, so the
	// changes of a schedule go through one queue, in order. A
	// slot's goroutine starts with its first message and ends
	// after IdleTimeout without any; at most one runs per slot.
	var workers sync.WaitGroup
	bar := newBarrier(h, cfg)
	slots := make([]*slot, cfg.Workers)
	for i := range slots {
		slots[i] = &slot{queue: make(chan jetstream.Msg, cfg.Batch)}
	}
	defer func() {
		for _, s := range slots {
			close(s.queue)
		}
		workers.Wait()
	}()

	dispatch := func(m jetstream.Msg) {
		key := h.Key(bridge.Message{Subject: m.Subject(), Header: bridge.Header(m.Headers())})
		f := fnv.New32a()
		f.Write([]byte(key))
		s := slots[f.Sum32()%uint32(len(slots))]
		s.queue <- m
		s.start(func() {
			workers.Add(1)
			cfg.Health.addWorker(1)
			go func() {
				defer workers.Done()
				defer cfg.Health.addWorker(-1)
				s.work(work, cfg, h, bar)
			}()
		})
	}

	// Stopped once the consumers drained, before the slots
	// close: the messages it still holds are delivered again.
	bar.start(dispatch)
	defer bar.close()

	for _, name := range cfg.Streams {
		cfg.Health.set(name, false)
	}

	// Every stream is started before consuming any, so a
	// misconfiguration fails at once; later losses are
	// recovered by supervise.
	var streams sync.WaitGroup
	defer streams.Wait()
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	for _, name := range cfg.Streams {
		c, err := startStream(streamCtx, js, name, cfg, dispatch, bar, nil)
		if err != nil {
			return err
		}

		streams.Go(func() {
			supervise(streamCtx, c)
		})
	}

	<-ctx.Done()
	// The deferred calls drain the consumers (no new messages),
	// then let the workers finish what they hold.
	time.AfterFunc(cfg.DrainTimeout, cancelWork)
	return ctx.Err()
}

// consumption is one stream being consumed.
type consumption struct {
	js       jetstream.JetStream
	name     string
	cfg      Config
	dispatch func(jetstream.Msg)
	bar      *barrier
	log      logger.Logger

	cc      jetstream.ConsumeContext
	created time.Time // of the stream, to tell a recreated one
	seen    time.Time // last time the consumer was known to exist
	check   chan struct{}
}

// startStream waits for the stream, creates or updates the
// consumer and starts consuming. A work-queue stream (the
// recommended retention for definitions) is always consumed
// from its start: it holds only what was not acknowledged.
// Otherwise prev is the consumption that was lost, if any: a
// recreated stream is consumed from its start, since all of it
// is new; a consumer lost from the same stream resumes from
// when it was last known to exist, and what it redelivers is
// ignored as already applied.
func startStream(ctx context.Context, js jetstream.JetStream, name string, cfg Config, dispatch func(jetstream.Msg), bar *barrier, prev *consumption) (*consumption, error) {
	log := cfg.Logger.With(logger.Fields{"stream": name, "consumer": cfg.Consumer})

	stream, err := waitForStream(ctx, js, name, log)
	if err != nil {
		return nil, err
	}
	created := stream.CachedInfo().Created

	filters, err := filtersFor(stream.CachedInfo().Config.Subjects, cfg.Subjects)
	if err != nil {
		return nil, fmt.Errorf("stream %s: %w", name, err)
	}

	consumerCfg := jetstream.ConsumerConfig{
		Durable:        cfg.Consumer,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        cfg.AckWait,
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		FilterSubjects: filters,
		// Enough in flight for every worker to fill a batch.
		MaxAckPending: max(cfg.Workers*cfg.Batch*2, 1000),
	}
	switch {
	case stream.CachedInfo().Config.Retention == jetstream.WorkQueuePolicy:
		// JetStream requires it, and it is what a work queue
		// means: what is left is what was not acknowledged.
		consumerCfg.DeliverPolicy = jetstream.DeliverAllPolicy
	case prev != nil && !created.Equal(prev.created):
		consumerCfg.DeliverPolicy = jetstream.DeliverAllPolicy
	case prev != nil:
		from := prev.seen.Add(-time.Second)
		consumerCfg.DeliverPolicy = jetstream.DeliverByStartTimePolicy
		consumerCfg.OptStartTime = &from
	case cfg.DeliverAll:
		consumerCfg.DeliverPolicy = jetstream.DeliverAllPolicy
	}

	cons, err := stream.Consumer(ctx, cfg.Consumer)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		cons, err = stream.CreateConsumer(ctx, consumerCfg)
	} else if err == nil {
		// The deliver policy of an existing consumer cannot
		// change; keep it and update the rest.
		info := cons.CachedInfo().Config
		consumerCfg.DeliverPolicy, consumerCfg.OptStartTime = info.DeliverPolicy, info.OptStartTime
		cons, err = stream.UpdateConsumer(ctx, consumerCfg)
	}
	if err != nil {
		return nil, fmt.Errorf("stream %s, consumer %s: %w", name, cfg.Consumer, err)
	}

	bar.consuming(name, stream, cons, filters)
	c := &consumption{
		js: js, name: name, cfg: cfg, dispatch: dispatch, bar: bar, log: log,
		created: created, seen: time.Now(), check: make(chan struct{}, 1),
	}

	c.cc, err = cons.Consume(dispatch, jetstream.ConsumeErrHandler(c.onError))
	if err != nil {
		return nil, fmt.Errorf("stream %s: consume: %w", name, err)
	}

	cfg.Health.set(name, true)
	log.Info("consuming", logger.Fields{"subjects": filters, "deliver": consumerCfg.DeliverPolicy.String()})
	return c, nil
}

// onError asks for a check when the consumer may be gone: the
// server said it was deleted, or heartbeats stopped (a server
// that lost its state never says so).
func (c *consumption) onError(_ jetstream.ConsumeContext, err error) {
	if errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrConsumerNotFound) ||
		errors.Is(err, jetstream.ErrNoHeartbeat) {
		select {
		case c.check <- struct{}{}:
		default:
		}
	}
}

// supervise checks that the consumer of c still exists and
// creates it again when it does not, until ctx ends.
func supervise(ctx context.Context, c *consumption) {
	ticker := time.NewTicker(c.cfg.CheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			c.cc.Drain()
			<-c.cc.Closed()
			return
		case <-ticker.C:
		case <-c.check:
		case <-c.cc.Closed():
		}

		err := c.exists(ctx)
		if err == nil || ctx.Err() != nil {
			continue
		}

		c.cc.Stop()
		c.cfg.Health.set(c.name, false)
		c.log.Warn("consumer lost, creating it again", logger.Fields{"error": err.Error()})

		for delay := 500 * time.Millisecond; ; delay = min(delay*2, 10*time.Second) {
			next, err := startStream(ctx, c.js, c.name, c.cfg, c.dispatch, c.bar, c)
			if err == nil {
				c.cfg.Health.restarts.Add(1)
				c = next
				break
			}
			if ctx.Err() != nil {
				return
			}
			c.log.Error(err, logger.Fields{"retry_in": delay.String()})
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
		}
	}
}

// exists returns an error when the consumer or its stream are
// gone, and nil when it exists or that cannot be told now (a
// disconnection, which the client recovers from by itself).
func (c *consumption) exists(ctx context.Context) error {
	select {
	case <-c.cc.Closed():
		return errors.New("consume stopped")
	default:
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	stream, err := c.js.Stream(ctx, c.name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return err
	}

	if err != nil {
		return nil
	}

	if !stream.CachedInfo().Created.Equal(c.created) {
		return errors.New("stream recreated")
	}

	if _, err := stream.Consumer(ctx, c.cfg.Consumer); errors.Is(err, jetstream.ErrConsumerNotFound) {
		return err
	} else if err != nil {
		return nil
	}

	c.seen = time.Now()
	return nil
}

// slot is the queue of one worker.
type slot struct {
	queue   chan jetstream.Msg
	running atomic.Bool
}

// start runs spawn unless the slot's worker is running.
func (s *slot) start(spawn func()) {
	if s.running.CompareAndSwap(false, true) {
		spawn()
	}
}

// work processes the messages of the slot in batches: it waits
// for one, takes whatever else is waiting up to Batch, hands
// them to h together and acknowledges each by its result. A
// message bar holds is left out, to be delivered again. It
// returns when the queue is closed, or after IdleTimeout
// without messages.
func (s *slot) work(ctx context.Context, cfg Config, h Handler, bar *barrier) {
	batch := make([]jetstream.Msg, 0, cfg.Batch)
	valid := make([]jetstream.Msg, 0, cfg.Batch)
	msgs := make([]bridge.Message, 0, cfg.Batch)
	idle := time.NewTimer(cfg.IdleTimeout)
	defer idle.Stop()

	for {
		var m jetstream.Msg
		select {
		case next, ok := <-s.queue:
			if !ok {
				return
			}
			m = next
		case <-idle.C:
			// A message dispatched after the check below finds
			// the slot stopped and starts a worker; one
			// dispatched before it is taken here.
			s.running.Store(false)
			if len(s.queue) == 0 || !s.running.CompareAndSwap(false, true) {
				return
			}
			idle.Reset(cfg.IdleTimeout)
			continue
		}

		batch = append(batch[:0], m)
	drain:
		for len(batch) < cfg.Batch {
			select {
			case m, ok := <-s.queue:
				if !ok {
					break drain
				}
				batch = append(batch, m)
			default:
				break drain
			}
		}

		msgs, valid = msgs[:0], valid[:0]
		for _, m := range batch {
			msg, err := toMessage(m)
			if err != nil {
				cfg.Logger.Error(fmt.Errorf("read message metadata: %w", err))
				ackLog(cfg.Logger, "nak", m.NakWithDelay(cfg.RetryDelay))
				continue
			}
			if bar.hold(ctx, m, msg) {
				continue
			}
			msgs = append(msgs, msg)
			valid = append(valid, m)
		}

		// The handler logs why it discards or retries; this only
		// records how many are redelivered.
		retried := 0
		var results []bridge.Result
		if len(msgs) > 0 {
			results = handleSafely(ctx, h, msgs, cfg.Logger)
		}

		for i, r := range results {
			m := valid[i]
			switch r.Outcome {
			case bridge.Ack:
				ackLog(cfg.Logger, "ack", m.Ack())
			case bridge.Discard:
				ackLog(cfg.Logger, "term", m.Term())
			default:
				retried++
				ackLog(cfg.Logger, "nak", m.NakWithDelay(cfg.RetryDelay))
			}
		}
		if retried > 0 {
			cfg.Logger.Debug("redelivering messages", logger.Fields{"messages": retried, "retry_in": cfg.RetryDelay.String()})
		}

		// Drop the references before waiting, so idle slots hold
		// no messages for the GC.
		clear(batch)
		clear(valid)
		for i := range msgs {
			releaseHeader(msgs[i].Header)
			msgs[i] = bridge.Message{}
		}

		idle.Reset(cfg.IdleTimeout)
	}
}

// ackLog records a failed ack, term or nak at debug: the message
// is only delivered again, and handling it twice is harmless.
func ackLog(log logger.Logger, what string, err error) {
	if err != nil {
		log.Debug(what+" failed", logger.Fields{"error": err.Error()})
	}
}

// handleSafely runs the handler, turning a panic into a retry
// of the batch instead of a crash: the messages are redelivered
// (and, past the consumer's MaxDeliver, dropped by JetStream)
// rather than taking the process down on every redelivery.
func handleSafely(ctx context.Context, h Handler, msgs []bridge.Message, log logger.Logger) (results []bridge.Result) {
	defer func() {
		if p := recover(); p != nil {
			err := fmt.Errorf("handler panic: %v", p)
			log.Error(err, logger.Fields{"messages": len(msgs), "stack": string(debug.Stack())})
			results = make([]bridge.Result, len(msgs))
			for i := range results {
				results[i] = bridge.Result{Outcome: bridge.Retry, Err: err}
			}
		}
	}()

	return h.Handle(ctx, msgs)
}

func waitForStream(ctx context.Context, js jetstream.JetStream, name string, log logger.Logger) (jetstream.Stream, error) {
	delay := 500 * time.Millisecond
	for {
		stream, err := js.Stream(ctx, name)
		if err == nil {
			return stream, nil
		}
		if !errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil, fmt.Errorf("stream %s: %w", name, err)
		}

		log.Info("waiting for stream", logger.Fields{"retry_in": delay.String()})

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}

		delay = min(delay*2, 10*time.Second)
	}
}

// filtersFor returns the filters that apply to a stream with the
// given subjects: those overlapping one of them. No filters
// means the whole stream; filters that match nothing in it are
// an error, as the stream would then be consumed for nothing.
func filtersFor(streamSubjects, filters []string) ([]string, error) {
	if len(filters) == 0 {
		return nil, nil
	}
	var out []string
	for _, f := range filters {
		for _, s := range streamSubjects {
			if subjectsCollide(f, s) {
				out = append(out, f)
				break
			}
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("none of the subjects %v is in the stream (%v)", filters, streamSubjects)
	}
	return out, nil
}

// subjectsCollide reports whether two NATS subjects, with
// wildcards, can match a common subject: "*" matches one token,
// ">" one or more at the end.
func subjectsCollide(a, b string) bool {
	at, bt := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; ; i++ {
		switch {
		case i == len(at) && i == len(bt):
			return true
		case i == len(at) || i == len(bt):
			return false
		case at[i] == ">" || bt[i] == ">":
			return true
		case at[i] == "*" || bt[i] == "*" || at[i] == bt[i]:
			continue
		default:
			return false
		}
	}
}

// headerPool recycles the header maps of inbound messages: one
// map per message is the biggest allocation of the ingest path.
// Handle is synchronous, so nothing reads a message's header
// once its batch was handled.
var headerPool = sync.Pool{New: func() any { return make(bridge.Header, 8) }}

// toMessage converts a JetStream message. Nats-* headers are
// transport controls (dedup id, expectations) and are not
// carried over to occurrences.
func toMessage(m jetstream.Msg) (bridge.Message, error) {
	meta, err := m.Metadata()
	if err != nil {
		return bridge.Message{}, err
	}

	// The bridge only reads inbound headers, so their values
	// are shared with the NATS message instead of copied.
	src := m.Headers()
	header := headerPool.Get().(bridge.Header)
	clear(header)
	for k, v := range src {
		if strings.HasPrefix(k, "Nats-") {
			continue
		}
		header[k] = v
	}

	return bridge.Message{
		Subject: m.Subject(),
		Header:  header,
		Data:    m.Data(),
		ID:      meta.Stream + ":" + strconv.FormatUint(meta.Sequence.Stream, 10),
		Time:    meta.Timestamp,
		// When the stream stored it orders the changes of a
		// schedule even when instances process them out of
		// order. Unlike the sequence, it keeps growing when the
		// stream is recreated or definitions move to another
		// stream; it relies on the server's clock not stepping
		// back between two changes of one schedule.
		Version: meta.Timestamp.UnixNano(),
	}, nil
}

// releaseHeader returns a message's header map to the pool.
// Call it once nothing reads the message any more: Handle is
// synchronous, so that is when its batch was handled.
func releaseHeader(h bridge.Header) {
	if h != nil {
		clear(h)
		headerPool.Put(h)
	}
}
