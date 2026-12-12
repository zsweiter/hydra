package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// ScheduleType is how a schedule fires.
type ScheduleType = string

const (
	ScheduleTypeCron     ScheduleType = "cron"     // a cron expression
	ScheduleTypeRRule    ScheduleType = "rrule"    // an RFC 5545 RRULE
	ScheduleTypeInterval ScheduleType = "interval" // a fixed interval
	ScheduleTypeOnce     ScheduleType = "once"     // one single time
)

// ScheduleRule says when a schedule fires. Build one with
// CronRule, RRuleRule, OnceRule or IntervalRule, and shape it
// with the With* methods: the embedded library's and the NATS
// SDK's own rule.
type ScheduleRule struct {
	// Type is ScheduleTypeCron, ScheduleTypeRRule,
	// ScheduleTypeInterval or ScheduleTypeOnce.
	Type ScheduleType

	// Expression holds the cron or RRULE expression.
	Expression string

	// Interval is the fixed interval, for ScheduleTypeInterval.
	Interval time.Duration

	// StartAt bounds the first occurrence (and is when a once
	// rule fires); EndAt bounds the last.
	StartAt, EndAt *time.Time

	// Timezone is the IANA zone of the rule ("America/Santiago");
	// UTC by default. Ignored for once rules.
	Timezone string

	// Offset shifts every occurrence; negative fires early.
	Offset time.Duration
}

// CronRule creates a cron-based recurrence rule.
func CronRule(expr string) ScheduleRule {
	return ScheduleRule{Type: ScheduleTypeCron, Expression: expr}
}

// RRuleRule creates an RFC 5545 RRULE recurrence rule.
func RRuleRule(expr string) ScheduleRule {
	return ScheduleRule{Type: ScheduleTypeRRule, Expression: expr}
}

// OnceRule creates a rule that fires a single time, at at.
func OnceRule(at time.Time) ScheduleRule {
	return ScheduleRule{Type: ScheduleTypeOnce, StartAt: &at}
}

// IntervalRule creates a fixed-interval recurrence rule.
func IntervalRule(d time.Duration) ScheduleRule {
	return ScheduleRule{Type: ScheduleTypeInterval, Interval: d}
}

// WithTimezone sets the IANA zone of the rule.
func (r ScheduleRule) WithTimezone(tz string) ScheduleRule {
	r.Timezone = tz
	return r
}

// WithStartAt bounds the first occurrence.
func (r ScheduleRule) WithStartAt(start time.Time) ScheduleRule {
	r.StartAt = &start
	return r
}

// WithEndAt bounds the last occurrence.
func (r ScheduleRule) WithEndAt(end time.Time) ScheduleRule {
	r.EndAt = &end
	return r
}

// WithOffset shifts every occurrence; negative fires early.
func (r ScheduleRule) WithOffset(d time.Duration) ScheduleRule {
	r.Offset = d
	return r
}

// wireRule is a rule as the gateway reads and writes it; the
// offset travels beside it.
type wireRule struct {
	Type       string     `json:"type"`
	Expression string     `json:"expression"`
	Timezone   string     `json:"timezone,omitempty"`
	Start      *time.Time `json:"start,omitempty"`
	End        *time.Time `json:"end,omitempty"`
}

func (r ScheduleRule) wire() (wireRule, error) {
	w := wireRule{Type: r.Type, Expression: r.Expression, Timezone: r.Timezone, Start: r.StartAt, End: r.EndAt}
	switch r.Type {
	case ScheduleTypeCron, ScheduleTypeRRule:
	case ScheduleTypeInterval:
		if r.Interval <= 0 {
			return w, invalidErr("rule.interval", errors.New("an interval rule needs a positive Interval"))
		}
		w.Expression = isoDuration(r.Interval)
	case ScheduleTypeOnce:
		if r.StartAt == nil {
			return w, invalidErr("rule.start", errors.New("a once rule needs StartAt"))
		}
		w.Expression, w.Start = r.StartAt.UTC().Format(time.RFC3339Nano), nil
	default:
		return w, invalidErr("rule.type", fmt.Errorf("%q: cron, rrule, interval or once", r.Type))
	}
	return w, nil
}

// UnmarshalJSON reads a rule as the gateway shows it.
func (r *ScheduleRule) UnmarshalJSON(b []byte) error {
	var w wireRule
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}

	*r = ScheduleRule{Type: w.Type, Expression: w.Expression, Timezone: w.Timezone, StartAt: w.Start, EndAt: w.End}
	switch w.Type {
	case ScheduleTypeInterval:
		d, err := parseISODuration(w.Expression)
		if err != nil {
			return err
		}
		r.Interval, r.Expression = d, ""
	case ScheduleTypeOnce:
		at, err := time.Parse(time.RFC3339Nano, w.Expression)
		if err != nil {
			return err
		}
		r.StartAt, r.Expression = &at, ""
	}
	return nil
}

// isoDuration writes d as an ISO 8601 duration: PT1H30M, -PT5M,
// PT0.5S.
func isoDuration(d time.Duration) string {
	var b strings.Builder
	if d < 0 {
		b.WriteByte('-')
		d = -d
	}

	b.WriteString("PT")
	if h := d / time.Hour; h > 0 {
		b.WriteString(strconv.FormatInt(int64(h), 10) + "H")
		d -= h * time.Hour
	}
	if m := d / time.Minute; m > 0 {
		b.WriteString(strconv.FormatInt(int64(m), 10) + "M")
		d -= m * time.Minute
	}
	if d > 0 || strings.HasSuffix(b.String(), "T") {
		b.WriteString(strconv.FormatFloat(d.Seconds(), 'f', -1, 64) + "S")
	}

	return b.String()
}

// parseISODuration reads the durations the gateway writes:
// [-]P[nD][T[nH][nM][n[.n]S]].
func parseISODuration(s string) (time.Duration, error) {
	orig, neg := s, strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	rest, ok := strings.CutPrefix(s, "P")
	if !ok || rest == "" {
		return 0, fmt.Errorf("hydra client: %q is not an ISO 8601 duration", orig)
	}

	var total float64
	units := map[byte]float64{'D': float64(24 * time.Hour), 'H': float64(time.Hour), 'M': float64(time.Minute), 'S': float64(time.Second)}
	inTime := false
	for rest != "" {
		if rest[0] == 'T' {
			inTime, rest = true, rest[1:]
			continue
		}
		i := strings.IndexAny(rest, "DHMS")
		if i <= 0 || (rest[i] == 'D') == inTime {
			return 0, fmt.Errorf("hydra client: %q is not an ISO 8601 duration", orig)
		}
		n, err := strconv.ParseFloat(rest[:i], 64)
		if err != nil {
			return 0, fmt.Errorf("hydra client: %q is not an ISO 8601 duration", orig)
		}
		total += n * units[rest[i]]
		rest = rest[i+1:]
	}
	if neg {
		total = -total
	}
	return time.Duration(total), nil
}
