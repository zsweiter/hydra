package rule

import (
	"sync"
	"sync/atomic"

	"github.com/zsweiter/hydra/domain"
)

// compileCacheSize is how many compiled rules each generation
// of the cache holds.
const compileCacheSize = 8192

// ruleKey identifies a rule exactly as Compile reads it: times
// to the nanosecond and in their zone, which RRULE evaluates
// BYHOUR and friends in.
type ruleKey struct {
	typ                    domain.ScheduleType
	expr, tz               string
	intervalMs, intervalNs int64
	offset                 int64
	hasStart, hasEnd       bool
	start, end             int64
	startZone              string
}

func keyOf(r domain.ScheduleRule) ruleKey {
	k := ruleKey{
		typ: r.Type, expr: r.Expression, tz: r.Timezone,
		intervalMs: r.IntervalMs, intervalNs: r.IntervalNanos, offset: int64(r.Offset),
	}

	if r.StartAt != nil {
		k.hasStart, k.start, k.startZone = true, r.StartAt.UnixNano(), r.StartAt.Location().String()
	}

	if r.EndAt != nil {
		k.hasEnd, k.end = true, r.EndAt.UnixNano()
	}

	return k
}

// compileCache keeps recently compiled cron and RRULE rules. A
// definition is compiled when it is validated, when its first
// occurrence is computed and when the scheduler takes it in;
// with the cache only the first pays. Compiled rules are safe
// for concurrent use, so entries are shared.
//
// Two generations bound it: when the current one fills up, it
// becomes the previous one and the oldest is dropped, so rules
// in use stay cached.
//
// Each generation is a sync.Map behind an atomic pointer: the
// get is lock-free (about 5x the mutex map under the ingest's
// concurrent compiles, measured), keys and values are
// immutable, and the rollover is one atomic swap, so exactly
// one generation moves to prev. The put count is approximate
// under concurrency — the bound is a heuristic, not a
// contract — and promotions count toward it, so the cache
// may roll over sooner than size puts. A miss only costs a
// recompile.
type compileCache struct {
	cur, prev atomic.Pointer[sync.Map]
	puts      atomic.Int64
	// rolling marks the rollover in progress: when the count
	// crosses the size, several puts may pass the check at
	// once, and each swap would discard a whole generation.
	// One claimant rolls; the rest go on.
	rolling atomic.Bool
}

func newCompileCache() *compileCache {
	c := &compileCache{}
	c.cur.Store(new(sync.Map))
	return c
}

var compiled = newCompileCache()

func (c *compileCache) get(k ruleKey) (domain.CompiledSchedule, bool) {
	if v, ok := c.cur.Load().Load(k); ok {
		return v.(domain.CompiledSchedule), true
	}

	if p := c.prev.Load(); p != nil {
		if v, ok := p.Load(k); ok {
			// Promote it into the current generation: it is
			// being used again.
			c.put(k, v.(domain.CompiledSchedule))
			return v.(domain.CompiledSchedule), true
		}
	}

	return nil, false
}

func (c *compileCache) put(k ruleKey, v domain.CompiledSchedule) {
	c.cur.Load().Store(k, v)
	if c.puts.Add(1) < compileCacheSize || !c.rolling.CompareAndSwap(false, true) {
		return
	}

	// One atomic swap: exactly one generation rolls to prev.
	c.prev.Store(c.cur.Swap(new(sync.Map)))
	c.puts.Store(0)
	c.rolling.Store(false)
}
