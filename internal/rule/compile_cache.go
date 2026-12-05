package rule

import (
	"sync"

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
type compileCache struct {
	mu        sync.Mutex
	cur, prev map[ruleKey]domain.CompiledSchedule
}

var compiled = &compileCache{cur: make(map[ruleKey]domain.CompiledSchedule)}

func (c *compileCache) get(k ruleKey) (domain.CompiledSchedule, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.cur[k]; ok {
		return v, true
	}

	if v, ok := c.prev[k]; ok {
		c.putLocked(k, v)
		return v, true
	}

	return nil, false
}

func (c *compileCache) put(k ruleKey, v domain.CompiledSchedule) {
	c.mu.Lock()
	c.putLocked(k, v)
	c.mu.Unlock()
}

func (c *compileCache) putLocked(k ruleKey, v domain.CompiledSchedule) {
	if len(c.cur) >= compileCacheSize {
		c.prev, c.cur = c.cur, make(map[ruleKey]domain.CompiledSchedule, compileCacheSize)
	}

	c.cur[k] = v
}
