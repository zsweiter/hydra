package rule

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/parsers"
)

// ErrZoneConflict reports a rule whose expression names a zone
// other than its Timezone.
var ErrZoneConflict = errors.New("timezone conflict")

// ErrStartConflict reports an RRULE whose DTSTART differs from
// the rule's StartAt.
var ErrStartConflict = errors.New("start conflict")

// errLocalZone rejects "Local", the host's zone: two instances
// on hosts in different zones would compute different times.
var errLocalZone = errors.New(`zone "Local" is the host's: name an IANA zone (America/Santiago) or UTC`)

// loadZone is parsers.LoadLocation, refusing "Local".
func loadZone(name string) error {
	if name == "Local" {
		return errLocalZone
	}
	_, err := parsers.LoadLocation(name)
	return err
}

// NormalizeZone settles the zone of a rule that can be given in
// two places: Timezone, and the expression itself (an RRULE
// DTSTART with a TZID or a Z, a cron CRON_TZ= or TZ= prefix).
// Nothing is ignored silently:
//
//   - a zone only in the expression becomes Timezone;
//   - two different zones are an error (ErrZoneConflict);
//   - an RRULE DTSTART without a zone (floating, local time in
//     RFC 5545) is read in Timezone: it is rewritten with a
//     TZID, which rrule-go would otherwise read in UTC;
//   - an RRULE UNTIL without a zone, which rrule-go also reads
//     in UTC, is rewritten in UTC from Timezone;
//   - an RRULE DTSTART other than StartAt is an error
//     (ErrStartConflict): the rule's phase and its start would
//     disagree;
//   - "Local", the host's zone, is refused anywhere.
//
// It runs when a rule is received (the queue's UpsertSchedule,
// the bridge), not on stored rules: the ones saved before are
// computed as they were.
func NormalizeZone(r domain.ScheduleRule) (domain.ScheduleRule, error) {
	if r.Timezone != "" {
		if err := loadZone(r.Timezone); err != nil {
			return r, fmt.Errorf("invalid timezone %q: %w", r.Timezone, err)
		}
	}
	switch r.Type {
	case domain.ScheduleCron:
		return normalizeCron(r)
	case domain.ScheduleRRule:
		return normalizeRRule(r)
	}
	return r, nil
}

func normalizeCron(r domain.ScheduleRule) (domain.ScheduleRule, error) {
	expr := strings.TrimSpace(r.Expression)
	var zone string
	for _, prefix := range [...]string{"CRON_TZ=", "TZ="} {
		if rest, ok := strings.CutPrefix(expr, prefix); ok {
			zone, _, _ = strings.Cut(rest, " ")
			break
		}
	}
	if zone == "" {
		return r, nil
	}
	if err := loadZone(zone); err != nil {
		return r, fmt.Errorf("invalid timezone %q in the cron expression: %w", zone, err)
	}
	return adopt(r, zone, "the cron expression's CRON_TZ")
}

func normalizeRRule(r domain.ScheduleRule) (domain.ScheduleRule, error) {
	e, err := parsers.SplitRRule(r.Expression)
	if err != nil {
		return r, fmt.Errorf("compile rrule: %w", err)
	}

	changed := false
	switch {
	case e.TZID != "":
		if err := loadZone(e.TZID); err != nil {
			return r, fmt.Errorf("invalid timezone %q in the RRULE DTSTART: %w", e.TZID, err)
		}
		if r, err = adopt(r, e.TZID, "the RRULE's DTSTART;TZID"); err != nil {
			return r, err
		}
	case e.UTC():
		if r.Timezone != "" && !isUTC(r.Timezone) {
			return r, fmt.Errorf("%w: timezone %q, but the RRULE's DTSTART %s is in UTC", ErrZoneConflict, r.Timezone, e.DTStart)
		}
		return r, checkStart(r, e)
	case e.Floating() && r.Timezone != "" && !isUTC(r.Timezone):
		e.TZID, changed = r.Timezone, true
	}

	if r.Timezone != "" && !isUTC(r.Timezone) {
		if i, until := e.Until(); i >= 0 && !strings.HasSuffix(until, "Z") {
			utc, err := toUTC(until, r.Timezone)
			if err != nil {
				return r, fmt.Errorf("compile rrule: UNTIL %q: %w", until, err)
			}
			e.Parts[i], changed = "UNTIL="+utc, true
		}
	}

	if err := checkStart(r, e); err != nil {
		return r, err
	}
	if changed {
		r.Expression = e.String()
	}
	return r, nil
}

// checkStart rejects a StartAt other than the RRULE's DTSTART,
// if both are given. RRULE has second precision.
func checkStart(r domain.ScheduleRule, e parsers.RRuleExpr) error {
	if r.StartAt == nil || e.DTStart == "" {
		return nil
	}

	zone := e.TZID
	if zone == "" {
		zone = r.Timezone
	}

	dtstart, err := instant(e.DTStart, zone)
	if err != nil {
		return fmt.Errorf("compile rrule: DTSTART %q: %w", e.DTStart, err)
	}

	if start := r.StartAt.Truncate(time.Second); !start.Equal(dtstart) {
		return fmt.Errorf("%w: start %s, but the RRULE's DTSTART is %s", ErrStartConflict,
			start.UTC().Format(time.RFC3339), dtstart.UTC().Format(time.RFC3339))
	}

	return nil
}

// instant reads an RRULE date or date-time: in UTC with a Z,
// else in zone (UTC when "").
func instant(value, zone string) (time.Time, error) {
	if v, ok := strings.CutSuffix(value, "Z"); ok {
		return time.ParseInLocation("20060102T150405", v, time.UTC)
	}
	if zone == "" {
		zone = "UTC"
	}

	loc, err := parsers.LoadLocation(zone)
	if err != nil {
		return time.Time{}, err
	}

	layout := "20060102T150405"
	if len(value) == len("20060102") {
		layout = "20060102"
	}

	return time.ParseInLocation(layout, value, loc)
}

// adopt makes zone, named in the expression (where), the rule's
// Timezone, unless it has another one.
func adopt(r domain.ScheduleRule, zone, where string) (domain.ScheduleRule, error) {
	switch {
	case r.Timezone == "":
		r.Timezone = zone
	case !sameZone(r.Timezone, zone):
		return r, fmt.Errorf("%w: timezone %q, but %s is %q", ErrZoneConflict, r.Timezone, where, zone)
	}
	return r, nil
}

// utcNames are the zone names of UTC.
var utcNames = map[string]bool{
	"UTC": true, "Etc/UTC": true, "UCT": true, "Etc/UCT": true,
	"Universal": true, "Etc/Universal": true, "Zulu": true, "Etc/Zulu": true,
}

func isUTC(zone string) bool { return utcNames[zone] }

func sameZone(a, b string) bool {
	return a == b || isUTC(a) && isUTC(b)
}

// toUTC converts an RRULE date (20260101) or local date-time
// (20260101T090000) in zone to a UTC date-time.
func toUTC(value, zone string) (string, error) {
	t, err := instant(value, zone)
	if err != nil {
		return "", err
	}

	return t.UTC().Format("20060102T150405Z"), nil
}
