package parsers

import (
	"time"

	"github.com/teambition/rrule-go"
)

// Zoned is a cron or RRULE schedule whose times are local times
// of a zone.
type Zoned interface {
	Schedule
	// Zone is the zone of its local times.
	Zone() *time.Location
	// InZone is the same schedule, its local times read in loc.
	InZone(loc *time.Location) Schedule
}

var (
	_ Zoned = (*SpecSchedule)(nil)
	_ Zoned = RRuleSchedule{}
)

func (s *SpecSchedule) Zone() *time.Location {
	return s.Location
}

func (s *SpecSchedule) InZone(loc *time.Location) Schedule {
	c := *s
	c.Location = loc
	return &c
}

func (s RRuleSchedule) Zone() *time.Location {
	return s.rrule.GetDTStart().Location()
}

// InZone keeps the local times of DTSTART and UNTIL, read in
// loc: the rule's phase and end are local times.
func (s RRuleSchedule) InZone(loc *time.Location) Schedule {
	from := s.Zone()
	opt := s.rrule.OrigOptions
	opt.Dtstart = sameLocal(s.rrule.GetDTStart(), loc)
	if !opt.Until.IsZero() {
		opt.Until = sameLocal(opt.Until.In(from), loc)
	}

	r, err := rrule.NewRRule(opt)
	if err != nil {
		// Unreachable: the options were valid in from.
		return s.WithDTStart(opt.Dtstart)
	}

	return newRRuleSchedule(r)
}

// sameLocal is t's local time in loc.
func sameLocal(t time.Time, loc *time.Location) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), loc)
}
