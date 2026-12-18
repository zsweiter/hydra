package natsbroker

import (
	"maps"
	"slices"
	"sync/atomic"
)

// Health reports whether Consume is consuming every stream.
// Its zero value is ready to use.
//
// The down set is copy-on-write: a write (a stream going up or
// down, rare) publishes a fresh immutable map behind an atomic
// pointer, so the readers — every /readyz probe and metrics
// scrape — never take a lock. Producers retry the swap if
// another one won first; the last one wins, which is the
// intended outcome: every set() names the stream's full state,
// not a delta.
type Health struct {
	down     atomic.Pointer[map[string]bool]
	restarts atomic.Int64
	workers  atomic.Int64

	barrierWaits    atomic.Int64
	barrierTimeouts atomic.Int64
}

func (h *Health) set(stream string, consuming bool) {
	if h == nil {
		return
	}

	for {
		cur := h.down.Load()
		next := make(map[string]bool, 8)
		if cur != nil {
			maps.Copy(next, *cur)
		}
		if consuming {
			delete(next, stream)
		} else {
			next[stream] = true
		}

		if h.down.CompareAndSwap(cur, &next) {
			return
		}
	}
}

// Down returns the streams not being consumed: not created
// yet, or whose consumer is being recreated.
func (h *Health) Down() []string {
	if h == nil {
		return nil
	}

	cur := h.down.Load()
	if cur == nil || len(*cur) == 0 {
		return nil
	}

	down := make([]string, 0, len(*cur))
	for name := range *cur {
		down = append(down, name)
	}
	slices.Sort(down)
	return down
}

// Restarts returns how many times a lost consumer was created
// again.
func (h *Health) Restarts() int64 {
	return h.restarts.Load()
}

// Workers returns how many workers are running now.
func (h *Health) Workers() int64 {
	return h.workers.Load()
}

func (h *Health) addWorker(n int64) {
	if h != nil {
		h.workers.Add(n)
	}
}

// BarrierWaits returns how many messages the barrier (see
// Barrierer) held, waiting for those published before it.
func (h *Health) BarrierWaits() int64 {
	return h.barrierWaits.Load()
}

// BarrierTimeouts returns how many held messages applied after
// BarrierTimeout, before those published earlier were
// processed: a message that keeps failing holds the rest.
func (h *Health) BarrierTimeouts() int64 {
	return h.barrierTimeouts.Load()
}

func (h *Health) addBarrierWait() {
	if h != nil {
		h.barrierWaits.Add(1)
	}
}

func (h *Health) addBarrierTimeout() {
	if h != nil {
		h.barrierTimeouts.Add(1)
	}
}
