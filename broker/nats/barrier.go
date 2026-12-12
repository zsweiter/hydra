package natsbroker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/pkg/logger"
)

// Barrierer is implemented by a Handler some of whose messages
// must apply after everything published before them in their
// stream, such as the change of a group, which applies to the
// members stored when it is processed (bridge.Bridge).
type Barrierer interface {
	Barrier(msg bridge.Message) bool
}

// barrierTick is how often held messages are checked, and how
// long an ack floor read is reused: many held messages make one
// request per stream and tick.
const barrierTick = 10 * time.Millisecond

// barrier holds the messages that must apply after everything
// published before them, until the consumer's ack floor (the
// stream sequence up to which every message was acknowledged,
// by every instance sharing the durable consumer) reaches them,
// or no message the consumer takes is stored between the floor
// and them. A held message waits apart, not in its worker, and
// is dispatched again once released; past BarrierTimeout it is
// released anyway, as it would apply without the barrier.
type barrier struct {
	h        Barrierer
	cfg      Config
	dispatch func(jetstream.Msg)
	floors   map[string]*floor // by stream name

	wake chan struct{}
	stop context.CancelFunc
	done chan struct{}
}

func newBarrier(h Handler, cfg Config) *barrier {
	b := &barrier{cfg: cfg, floors: map[string]*floor{}, wake: make(chan struct{}, 1)}
	b.h, _ = h.(Barrierer)
	for _, name := range cfg.Streams {
		b.floors[name] = &floor{held: map[uint64]*held{}, released: map[uint64]bool{}}
	}
	return b
}

// held is a message the barrier holds.
type held struct {
	m     jetstream.Msg
	since time.Time
}

// start checks the held messages until closed, dispatching
// those released.
func (b *barrier) start(dispatch func(jetstream.Msg)) {
	b.dispatch = dispatch
	ctx, cancel := context.WithCancel(context.Background())
	b.stop, b.done = cancel, make(chan struct{})
	go func() {
		defer close(b.done)
		b.run(ctx)
	}()
}

// close stops checking, and has the held messages delivered
// again, to this instance or another.
func (b *barrier) close() {
	b.stop()
	<-b.done
	for _, f := range b.floors {
		f.mu.Lock()
		for seq, h := range f.held {
			ackLog(b.cfg.Logger, "nak", h.m.Nak())
			delete(f.held, seq)
		}
		f.mu.Unlock()
	}
}

func (b *barrier) run(ctx context.Context) {
	ticker := time.NewTicker(barrierTick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.wake:
		}
		for {
			waiting := 0
			for name, f := range b.floors {
				for _, m := range f.release(ctx, b.cfg, name) {
					b.dispatch(m)
				}
				waiting += f.waiting()
			}
			if waiting == 0 {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}
}

// hold reports whether m must wait; it is then held, and
// dispatched again once released.
func (b *barrier) hold(ctx context.Context, m jetstream.Msg, msg bridge.Message) bool {
	if b.h == nil || !b.h.Barrier(msg) {
		return false
	}
	meta, err := m.Metadata()
	if err != nil {
		return false
	}
	f := b.floors[meta.Stream]
	if f == nil {
		return false
	}

	seq := meta.Sequence.Stream
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.released[seq] {
		delete(f.released, seq)
		return false
	}
	if f.reached(ctx, seq) {
		return false
	}
	if h, ok := f.held[seq]; ok {
		// Delivered again while held (past AckWait): the
		// latest delivery is the one to acknowledge.
		h.m = m
		return true
	}

	f.held[seq] = &held{m: m, since: time.Now()}
	b.cfg.Health.addBarrierWait()
	select {
	case b.wake <- struct{}{}:
	default:
	}
	return true
}

// consuming sets the consumer of a stream, and the subjects it
// takes, when it starts or is created again: its ack floor
// starts over.
func (b *barrier) consuming(name string, stream jetstream.Stream, cons jetstream.Consumer, filters []string) {
	if f := b.floors[name]; f != nil {
		if len(filters) == 0 {
			filters = []string{">"}
		}

		f.mu.Lock()
		defer f.mu.Unlock()
		f.stream, f.cons, f.filters = stream, cons, filters
		f.at, f.read = 0, time.Time{}
	}
}

// floor is how far the consumer of one stream acknowledged, and
// the messages held until it reaches them.
type floor struct {
	mu      sync.Mutex
	stream  jetstream.Stream
	cons    jetstream.Consumer
	filters []string
	at      uint64    // every sequence up to it is acknowledged
	read    time.Time // when at was read

	held     map[uint64]*held // by stream sequence
	released map[uint64]bool  // dispatched again, not to hold
}

func (f *floor) waiting() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.held)
}

// release returns the held messages the floor reached, and
// those held past BarrierTimeout, lowest sequence first.
func (f *floor) release(ctx context.Context, cfg Config, stream string) []jetstream.Msg {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.held) == 0 {
		return nil
	}

	seqs := make([]uint64, 0, len(f.held))
	for seq := range f.held {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)

	var out []jetstream.Msg
	for _, seq := range seqs {
		h := f.held[seq]
		if !f.reached(ctx, seq) {
			waited := time.Since(h.since)
			if waited < cfg.BarrierTimeout {
				continue
			}
			cfg.Health.addBarrierTimeout()
			cfg.Logger.Warn("applying a group change before what was published earlier", logger.Fields{
				"stream": stream, "sequence": seq, "waited": waited.String(),
			})
		}
		delete(f.held, seq)
		f.released[seq] = true
		out = append(out, h.m)
	}
	return out
}

// reached reports whether every message the consumer takes
// before seq was acknowledged. f.mu is held.
func (f *floor) reached(ctx context.Context, seq uint64) bool {
	if f.at+1 < seq && f.cons != nil && time.Since(f.read) >= barrierTick {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		f.read = time.Now()
		if info, err := f.cons.Info(ctx); err == nil {
			f.at = max(f.at, info.AckFloor.Stream)
			if f.at+1 < seq && f.noneBefore(ctx, seq) {
				f.at = seq - 1
			}
		}
		cancel()
	}
	return f.at+1 >= seq
}

// noneBefore reports whether the stream holds no message the
// consumer takes between the ack floor and seq. The server
// moves the floor when a message is acknowledged, to below the
// lowest one pending, so a floor read before seq was delivered
// can stay behind messages the consumer does not take; and
// those it takes after the floor are pending (acknowledged,
// they would have moved it).
func (f *floor) noneBefore(ctx context.Context, seq uint64) bool {
	for _, filter := range f.filters {
		m, err := f.stream.GetMsg(ctx, f.at+1, jetstream.WithGetMsgSubject(filter))
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil || m.Sequence < seq {
			return false
		}
	}
	return true
}
