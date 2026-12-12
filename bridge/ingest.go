package bridge

import (
	"context"
	"errors"
	"hash/fnv"
	"runtime"
	"sync"
	"sync/atomic"
)

// ErrIngestClosed reports a Submit after Close.
var ErrIngestClosed = errors.New("bridge: ingest closed")

// IngestConfig configures an Ingest.
type IngestConfig struct {
	// Workers is how many batches are handled at once (default
	// GOMAXPROCS). Messages of one schedule always go to the
	// same worker, so they apply in order.
	Workers int

	// Batch is the most messages handled, and saved, at once
	// (default 100). Calls arriving while a worker is busy
	// share its next batch; a call alone is not delayed.
	Batch int
}

// Ingest feeds a Bridge definitions that do not come from a
// broker, e.g. from an HTTP gateway, and returns their results
// once saved: the synchronous counterpart of a broker consumer.
//
// Like a consumer, it sends the messages of one schedule to the
// same worker (see Bridge.Key), so concurrent changes of a
// schedule apply in the order they were submitted, and calls
// that arrive together share one store write.
//
// A message without Version is versioned when submitted, from
// this process's clock: changes of one schedule submitted here
// and published on the broker are ordered by the two clocks,
// which must agree (NTP). Send each schedule's changes through
// one of them.
type Ingest struct {
	b      *Bridge
	batch  int
	shards []chan *ingestCall
	wg     sync.WaitGroup
	mu     sync.RWMutex // held to send: Close waits for senders
	closed bool
	last   atomic.Int64 // the last version assigned
}

// ingestCall is the part of one Submit handled by one worker.
type ingestCall struct {
	ctx     context.Context
	msgs    []Message
	results []Result
	done    chan struct{}
}

// NewIngest starts an Ingest feeding b. Close stops it.
func NewIngest(b *Bridge, cfg IngestConfig) *Ingest {
	if cfg.Workers <= 0 {
		cfg.Workers = runtime.GOMAXPROCS(0)
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 100
	}

	in := &Ingest{b: b, batch: cfg.Batch, shards: make([]chan *ingestCall, cfg.Workers)}
	for i := range in.shards {
		ch := make(chan *ingestCall, cfg.Batch)
		in.shards[i] = ch
		in.wg.Go(func() { in.work(ch) })
	}
	return in
}

// Submit handles msgs and returns one result per message, in
// order, once they are saved (see Bridge.Handle). Messages
// without Time or Version get the current time and the next
// version. If ctx ends first it returns ctx's error: messages
// already queued are still handled, and their results lost.
func (in *Ingest) Submit(ctx context.Context, msgs []Message) ([]Result, error) {
	if len(msgs) == 0 {
		return nil, nil
	}

	msgs = in.stamp(msgs)

	// One call per worker, each with its messages in order.
	parts := map[int]*ingestCall{}
	var order []int
	where := make([]int, len(msgs)) // the worker of each message
	for i, msg := range msgs {
		h := fnv.New32a()
		h.Write([]byte(in.b.Key(msg)))
		w := int(h.Sum32() % uint32(len(in.shards)))
		c := parts[w]
		if c == nil {
			c = &ingestCall{ctx: ctx, done: make(chan struct{})}
			parts[w] = c
			order = append(order, w)
		}
		c.msgs = append(c.msgs, msg)
		where[i] = w
	}

	in.mu.RLock()
	if in.closed {
		in.mu.RUnlock()
		return nil, ErrIngestClosed
	}
	for _, w := range order {
		select {
		case in.shards[w] <- parts[w]:
		case <-ctx.Done():
			in.mu.RUnlock()
			return nil, ctx.Err()
		}
	}
	in.mu.RUnlock()

	for _, w := range order {
		select {
		case <-parts[w].done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	results := make([]Result, len(msgs))
	next := map[int]int{}
	for i, w := range where {
		results[i] = parts[w].results[next[w]]
		next[w]++
	}
	return results, nil
}

// stamp returns msgs with Time and Version set where missing,
// in a copy: versions increase with each message, even within
// one clock tick, so later messages are newer.
func (in *Ingest) stamp(msgs []Message) []Message {
	out := make([]Message, len(msgs))
	now := in.b.now()
	for i, msg := range msgs {
		if msg.Time.IsZero() {
			msg.Time = now
		}
		if msg.Version == 0 {
			msg.Version = in.nextVersion(now.UnixNano())
		}
		out[i] = msg
	}
	return out
}

func (in *Ingest) nextVersion(now int64) int64 {
	for {
		last := in.last.Load()
		v := max(now, last+1)
		if in.last.CompareAndSwap(last, v) {
			return v
		}
	}
}

// work handles the calls of one worker: each batch takes the
// calls already waiting, up to the batch size.
func (in *Ingest) work(ch chan *ingestCall) {
	for c := range ch {
		calls := []*ingestCall{c}
		n := len(c.msgs)
	gather:
		for n < in.batch {
			select {
			case more, ok := <-ch:
				if !ok {
					break gather
				}
				calls = append(calls, more)
				n += len(more.msgs)
			default:
				break gather
			}
		}
		in.handle(calls, n)
	}
}

// handle handles calls in one Bridge.Handle. A call whose
// context ended before is not handled: its caller is gone.
func (in *Ingest) handle(calls []*ingestCall, n int) {
	live := calls[:0:0]
	msgs := make([]Message, 0, n)
	for _, c := range calls {
		if err := c.ctx.Err(); err != nil {
			c.results = make([]Result, len(c.msgs))
			for i := range c.results {
				c.results[i] = Result{Outcome: Retry, Err: err}
			}
			close(c.done)
			continue
		}
		live = append(live, c)
		msgs = append(msgs, c.msgs...)
	}
	if len(msgs) == 0 {
		return
	}

	// Not a caller's context: the batch is shared, and once
	// started it is saved whoever is still waiting.
	results := in.b.Handle(context.Background(), msgs)
	for _, c := range live {
		c.results, results = results[:len(c.msgs)], results[len(c.msgs):]
		close(c.done)
	}
}

// Close stops accepting messages and returns once those
// already submitted are handled.
func (in *Ingest) Close() {
	in.mu.Lock()
	if !in.closed {
		in.closed = true
		for _, ch := range in.shards {
			close(ch)
		}
	}
	in.mu.Unlock()
	in.wg.Wait()
}
