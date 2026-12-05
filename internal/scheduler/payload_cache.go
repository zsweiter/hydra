package scheduler

import (
	"time"

	"github.com/zsweiter/hydra/domain"
)

// payloadCacheSize is how many schedule payloads each
// generation of the cache holds.
const payloadCacheSize = 16384

// payload is what a schedule revision carries besides its
// timing: what its occurrences publish or run.
type payload struct {
	updatedAt time.Time
	version   int64
	data      []byte
	metadata  map[string]string
}

// payloadCache keeps the payload of recently fired schedules
// by revision. A revision is its UpdatedAt and Version: every
// save sets UpdatedAt (claims do not), and Version tells apart
// two saves within the same millisecond when the bridge sets
// it. Changes saved by this instance are dropped on their
// event (see drainEvents).
//
// Payloads are shared, read-only, by the jobs built from them.
// Two generations bound the cache, as compileCache.
type payloadCache struct {
	cur, prev map[string]payload
}

func (c *payloadCache) has(id string) bool {
	if _, ok := c.cur[id]; ok {
		return true
	}
	_, ok := c.prev[id]
	return ok
}

// fill sets the payload of a schedule loaded without it, and
// reports false when none is cached for its revision.
func (c *payloadCache) fill(sch *domain.JobSchedule) bool {
	p, ok := c.cur[sch.ID]
	if !ok {
		if p, ok = c.prev[sch.ID]; ok {
			c.store(sch.ID, p)
		}
	}
	if !ok || !p.updatedAt.Equal(sch.UpdatedAt) || p.version != sch.Version {
		return false
	}

	sch.Data, sch.Metadata = p.data, p.metadata
	return true
}

func (c *payloadCache) put(sch *domain.JobSchedule) {
	c.store(sch.ID, payload{updatedAt: sch.UpdatedAt, version: sch.Version, data: sch.Data, metadata: sch.Metadata})
}

func (c *payloadCache) store(id string, p payload) {
	if c.cur == nil {
		c.cur = make(map[string]payload)
	}
	if len(c.cur) >= payloadCacheSize {
		c.prev, c.cur = c.cur, make(map[string]payload, payloadCacheSize)
	}
	c.cur[id] = p
}

func (c *payloadCache) drop(id string) {
	delete(c.cur, id)
	delete(c.prev, id)
}
