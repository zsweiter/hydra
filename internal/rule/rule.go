// Package rule compiles schedule rules and computes the
// occurrences every entry point needs: the queue API (package
// hydra), the broker bridge and the scheduler itself all
// validate, prepare and resume schedules here, so they accept
// the same rules and agree on the same times.
package rule

import (
	"time"

	"github.com/zsweiter/hydra/domain"
)

// Validate checks that a rule is well formed, that its
// expression and time zone parse, and that it can match at all.
func Validate(r domain.ScheduleRule) error {
	_, err := Compile(r)
	return err
}

// FirstAfter returns the first occurrence of r after t.
func FirstAfter(r domain.ScheduleRule, t time.Time) (time.Time, bool, error) {
	c, err := Compile(r)
	if err != nil {
		return time.Time{}, false, err
	}

	next, ok := c.Next(t.UTC())
	return next, ok, nil
}

// Resume makes a paused schedule active again from its first
// occurrence after now, or finished when it has none left.
// Occurrences due while it was paused are skipped, whatever its
// misfire policy.
func Resume(sch *domain.JobSchedule, now time.Time) error {
	next, ok, err := FirstAfter(sch.Rule, now)
	if err != nil {
		return err
	}

	sch.Status, sch.NextRunAt = domain.ScheduleActive, &next
	if !ok {
		sch.Status, sch.NextRunAt = domain.ScheduleFinished, nil
	}

	return nil
}
