package natsbroker

import (
	"slices"
	"sync"
	"sync/atomic"
)

// Health reports whether Consume is consuming every stream.
// Its zero value is ready to use.
type Health struct {
	mu       sync.Mutex
	down     map[string]bool
	restarts atomic.Int64
	workers  atomic.Int64
}

func (h *Health) set(stream string, consuming bool) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.down == nil {
		h.down = map[string]bool{}
	}
	if consuming {
		delete(h.down, stream)
	} else {
		h.down[stream] = true
	}
}

// Down returns the streams not being consumed: not created
// yet, or whose consumer is being recreated.
func (h *Health) Down() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var down []string
	for name := range h.down {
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
