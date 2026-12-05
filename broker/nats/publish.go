package natsbroker

import (
	"context"

	"slices"

	"sync"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/bridge"
	"time"
)

// Publisher publishes occurrences to JetStream, using the
// occurrence id as Nats-Msg-Id so the stream drops a repeat
// within its deduplication window.
type Publisher struct {
	js jetstream.JetStream

	// Timeout bounds how long PublishBatch waits for the
	// acknowledgements; unacknowledged messages are reported as
	// failed and delivered again later. Default 10s.
	Timeout time.Duration
}

func NewPublisher(js jetstream.JetStream) *Publisher {
	return &Publisher{js: js, Timeout: 10 * time.Second}
}

var _ bridge.BatchPublisher = (*Publisher)(nil)

func (p *Publisher) Publish(ctx context.Context, msg bridge.Message) error {
	_, err := p.js.PublishMsg(ctx, natsMsg(msg), jetstream.WithMsgID(msg.ID))
	return err
}

// ackSlices reuses the futures slice of PublishBatch.
var ackSlices = sync.Pool{New: func() any { return new([]jetstream.PubAckFuture) }}

// PublishBatch publishes msgs asynchronously, so the batch
// costs about one round trip instead of one per message, and
// waits for every acknowledgement (or ctx).
func (p *Publisher) PublishBatch(ctx context.Context, msgs []bridge.Message) []error {
	if p.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.Timeout)
		defer cancel()
	}

	var errs []error
	fail := func(i int, err error) {
		if errs == nil {
			errs = make([]error, len(msgs))
		}
		errs[i] = err
	}

	ackp := ackSlices.Get().(*[]jetstream.PubAckFuture)
	acks := slices.Grow((*ackp)[:0], len(msgs))[:len(msgs)]
	defer func() {
		clear(acks)
		*ackp = acks[:0]
		ackSlices.Put(ackp)
	}()
	for i, msg := range msgs {
		f, err := p.js.PublishMsgAsync(natsMsg(msg), jetstream.WithMsgID(msg.ID))
		if err != nil {
			fail(i, err)
			continue
		}
		acks[i] = f
	}

	for i, f := range acks {
		if f == nil {
			continue
		}
		select {
		case <-f.Ok():
		case err := <-f.Err():
			fail(i, err)
		case <-ctx.Done():
			fail(i, ctx.Err())
		}
	}
	return errs
}

// natsMsg wraps msg without copying: the header map becomes the
// message's, as the bridge builds a new one per message.
func natsMsg(msg bridge.Message) *nats.Msg {
	return &nats.Msg{Subject: msg.Subject, Data: msg.Data, Header: nats.Header(msg.Header)}
}
