package rule

import (
	"strings"
	"time"

	"github.com/zsweiter/hydra/domain"
)

// rezoneReach bounds how far from a stored occurrence its
// replacement is looked for: zone changes move offsets by an
// hour, two at most.
const rezoneReach = 3 * time.Hour

// Rezone checks that next, a NextRunAt stored for rule r, is
// still one of its occurrences, as c computes them now. A stored
// time is an instant computed with the zone data of its day: when
// the zone's rules change (a tzdata update moves or drops a
// daylight saving change) or the way local times are settled
// does, the local time it stood for is now another instant.
//
// It returns the occurrence that replaces next, the nearest to
// it (the earlier on a tie) within rezoneReach and after the
// last run, and true when next must be replaced. Only cron and
// RRULE rules in a zone are checked: intervals and single
// occurrences are instants.
func Rezone(r domain.ScheduleRule, c domain.CompiledSchedule, next time.Time, lastRun *time.Time) (time.Time, bool) {
	if !zonedRule(r) || c == nil || next.IsZero() {
		return next, false
	}

	// Stores keep milliseconds; occurrences have seconds.
	after, ok := c.Next(next.Add(-time.Millisecond))
	if !ok || after.UnixMilli() == next.UnixMilli() {
		return next, false
	}

	from := next.Add(-rezoneReach)
	if lastRun != nil && lastRun.After(from) {
		from = *lastRun
	}

	var before time.Time
	for t, ok := c.Next(from); ok && t.Before(next); t, ok = c.Next(t) {
		before = t
	}
	if !before.IsZero() && next.Sub(before) <= after.Sub(next) {
		return before, true
	}

	return after, true
}

// zonedRule reports whether r's times are local times of a zone
// that may change offset.
func zonedRule(r domain.ScheduleRule) bool {
	switch r.Type {
	case domain.ScheduleCron:
		if strings.Contains(r.Expression, "TZ=") {
			return true
		}
	case domain.ScheduleRRule:
		if strings.Contains(r.Expression, "TZID=") {
			return true
		}
	default:
		return false
	}
	return r.Timezone != "" && !isUTC(r.Timezone)
}
