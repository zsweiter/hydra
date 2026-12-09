package rule

import (
	"time"

	"github.com/zsweiter/hydra/internal/parsers"
)

// wallSchedule evaluates a cron or RRULE schedule on local
// times, then settles each one to an instant in its zone as RFC
// 5545 (3.3.5) does. The parsers evaluated in the zone itself
// get daylight saving changes wrong:
//
//   - a local time that does not exist, skipped when the clocks
//     go forward (00:30 in Santiago the day summer time
//     starts), is lost; rrule-go loses that whole day for a
//     daily rule (23:30 too). It is read with the offset before
//     the gap: it fires at the instant it would have had;
//   - a local time that exists twice, when the clocks go back
//     (23:30 in Santiago the day winter time starts), fires on
//     both with cron. Only its first instant counts.
//
// The inner schedule runs in UTC, where local times have no
// gaps nor repeats: its times are the zone's local times.
type wallSchedule struct {
	inner parsers.Schedule
	loc   *time.Location
}

func newWallSchedule(z parsers.Zoned) wallSchedule {
	return wallSchedule{inner: z.InZone(time.UTC), loc: z.Zone()}
}

// maxRepeats bounds the local times skipped because their first
// instant was already due: an hour repeated, a rule every second.
const maxRepeats = 2 * 3600

func (s wallSchedule) Next(after time.Time) time.Time {
	w := wall(after.In(s.loc))
	for range maxRepeats {
		next := s.inner.Next(w)
		if next.IsZero() {
			return next
		}
		if t := s.instant(next); t.After(after) {
			return t
		}
		// A local time of an hour repeated whose first instant
		// was due already.
		w = next
	}

	return time.Time{}
}

// wall is t's local time, as a UTC time.
func wall(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}

// zoneLookaround finds the offsets around a local time: changes
// are never this close to each other.
const zoneLookaround = 26 * time.Hour

// instant settles the local time w (as a UTC time) in the zone.
// Go's time.Date picks either side of a change; RFC 5545 reads
// a local time in a gap with the offset before it, and one that
// repeats as its first instant.
func (s wallSchedule) instant(w time.Time) time.Time {
	t := time.Date(w.Year(), w.Month(), w.Day(), w.Hour(), w.Minute(), w.Second(), w.Nanosecond(), s.loc)
	before, after := s.offset(t.Add(-zoneLookaround)), s.offset(t.Add(zoneLookaround))
	if before == after {
		return t
	}

	a := w.Add(-time.Duration(before) * time.Second) // read with the offset before
	b := w.Add(-time.Duration(after) * time.Second)  // read with the offset after
	validA, validB := s.offset(a) == before, s.offset(b) == after
	switch {
	case validA && validB: // repeated: its first instant
		if b.Before(a) {
			return b
		}
		return a
	case validB:
		return b
	default: // valid before the change, or in the gap
		return a
	}
}

func (s wallSchedule) offset(t time.Time) int {
	_, off := t.In(s.loc).Zone()
	return off
}

// hasTransitions reports whether loc may change offset: UTC and
// the host's zone (left as the parsers read it) are not
// settled.
func hasTransitions(loc *time.Location) bool {
	if loc == nil || loc == time.UTC || loc == time.Local {
		return false
	}

	return !isUTC(loc.String())
}
