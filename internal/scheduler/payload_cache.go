package scheduler

import (
	"container/list"
	"time"
	"weak"

	"github.com/zsweiter/hydra/domain"
)

// payloadStrongEntries caps the strong part of the cache by
// default; the weak part is bounded by the GC, not by us.
const payloadStrongEntries = 4096

// defaultPayloadStrongBytes is the data budget of the strong
// part of the cache: payloads of recently fired schedules, LRU
// by bytes. SetPayloadCacheBudget changes it per scheduler.
const defaultPayloadStrongBytes = 16 << 20 // 16 MiB

// payload is what a schedule revision carries besides its
// timing: what its occurrences publish or run.
type payload struct {
	updatedAt time.Time
	version   int64
	data      []byte
	metadata  map[string]string
}

// payloadCache keeps the payload of recently fired schedules by
// revision. A revision is its UpdatedAt and Version: every save
// sets UpdatedAt (claims do not), and Version tells apart two
// saves within the same millisecond when the bridge sets it.
// Changes saved by this instance are dropped on their event
// (see drainEvents).
//
// Payloads are shared, read-only, by the jobs built from them.
// Two parts bound the cache, at very different costs:
//
//   - a strong LRU, by bytes and entries: the payloads of the
//     schedules firing now and again stay readable without a
//     store round trip;
//   - a weak map over everything else: it costs a pointer per
//     revision, and the Green Tea GC reclaims the payload the
//     moment nothing needs it. A schedule that fires again
//     after a GC is read in full again, once.
//
// So idle memory follows what actually fires, instead of
// holding every payload that ever fired until a generation
// rolled over. Only Run's goroutine uses it.
type payloadCache struct {
	strong map[string]*list.Element // id -> element of order
	order  *list.List               // *strongPayload, oldest first
	bytes  int

	// budgetBytes is the data budget of strong; budgetEntries
	// caps its length.
	budgetBytes, budgetEntries int

	weak map[string]weak.Pointer[payload]
}

// newPayloadCache builds a cache with the default budgets.
func newPayloadCache() payloadCache {
	return payloadCache{
		budgetBytes:   defaultPayloadStrongBytes,
		budgetEntries: payloadStrongEntries,
	}
}

// strongPayload pairs an id with its payload: the eviction list
// needs both, and it keeps the payload out of the element scan.
type strongPayload struct {
	id string
	p  payload
}

// matches reports whether p is the payload of sch's revision.
func (p payload) matches(sch *domain.JobSchedule) bool {
	return p.updatedAt.Equal(sch.UpdatedAt) && p.version == sch.Version
}

func (c *payloadCache) has(id string) bool {
	if _, ok := c.strong[id]; ok {
		return true
	}

	if wp, ok := c.weak[id]; ok {
		return wp.Value() != nil
	}

	return false
}

// fill sets the payload of a schedule loaded without it, and
// reports false when none is cached for its revision.
func (c *payloadCache) fill(sch *domain.JobSchedule) bool {
	if el, ok := c.strong[sch.ID]; ok {
		sp := el.Value.(*strongPayload)
		if sp.p.matches(sch) {
			c.order.MoveToBack(el)
			sch.Data, sch.Metadata = sp.p.data, sp.p.metadata
			return true
		}
		// A stale revision: it is not this schedule's payload.
		c.removeStrong(sch.ID, el)
	}

	if wp, ok := c.weak[sch.ID]; ok {
		p := wp.Value()
		if p == nil {
			delete(c.weak, sch.ID)
			return false
		}
		if p.matches(sch) {
			sch.Data, sch.Metadata = p.data, p.metadata
			// Resurrected: it is being used, so it takes the
			// strong place the LRU keeps for recent payloads.
			c.strongen(sch.ID, *p)
			return true
		}
	}
	return false
}

func (c *payloadCache) put(sch *domain.JobSchedule) {
	c.store(sch.ID, payload{updatedAt: sch.UpdatedAt, version: sch.Version, data: sch.Data, metadata: sch.Metadata})
}

// store caches one revision's payload: weakly always, and in
// the strong LRU while it fits its budget.
func (c *payloadCache) store(id string, p payload) {
	if c.weak == nil {
		c.weak = make(map[string]weak.Pointer[payload])
	} else if len(c.weak) > 2*c.budgetEntries {
		c.pruneWeak()
	}

	c.weak[id] = weak.Make(&p)
	c.strongen(id, p)
}

// strongen inserts into the strong LRU, evicting the oldest
// payloads until the new one fits its budget. A payload larger
// than the whole budget stays weak only.
func (c *payloadCache) strongen(id string, p payload) {
	if old, ok := c.strong[id]; ok {
		// Already cached: replace it, keeping its place.
		sp := old.Value.(*strongPayload)
		c.bytes += len(p.data) - len(sp.p.data)
		if c.bytes > c.budgetBytes && c.order.Len() > 1 {
			c.removeStrong(id, old)
		} else {
			sp.p = p
			c.order.MoveToBack(old)
			return
		}
	}

	if len(p.data) > c.budgetBytes {
		return
	}
	for c.order != nil && (c.bytes+len(p.data) > c.budgetBytes || c.order.Len() >= c.budgetEntries) {
		c.evict()
	}

	if c.strong == nil {
		c.strong = make(map[string]*list.Element)
		c.order = list.New()
	}

	sp := &strongPayload{id: id, p: p}
	el := c.order.PushBack(sp)
	c.strong[id] = el
	c.bytes += len(p.data)
}

// removeStrong drops a payload from the strong LRU.
func (c *payloadCache) removeStrong(id string, el *list.Element) {
	sp := el.Value.(*strongPayload)
	c.bytes -= len(sp.p.data)
	c.order.Remove(el)
	delete(c.strong, id)
}

// evict drops the least recently used payload from strong.
func (c *payloadCache) evict() {
	el := c.order.Front()
	if el == nil {
		return
	}

	sp := el.Value.(*strongPayload)
	c.bytes -= len(sp.p.data)
	c.order.Remove(el)
	delete(c.strong, sp.id)
}

// pruneWeak deletes the weak entries whose payload the GC
// already reclaimed. Runs at most once per 2x payloadStrongEntries
// puts, and it is O(len(weak)).
func (c *payloadCache) pruneWeak() {
	for id, wp := range c.weak {
		if wp.Value() == nil {
			delete(c.weak, id)
		}
	}
}

func (c *payloadCache) drop(id string) {
	if el, ok := c.strong[id]; ok {
		c.removeStrong(id, el)
	}
	delete(c.weak, id)
}
