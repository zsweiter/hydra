package parsers

import (
	"errors"
	"strings"
)

// RRuleExpr is an RRULE expression split as rrule-go reads it,
// to find what carries a zone: the DTSTART anchor, on a line
// of its own (DTSTART;TZID=America/Santiago:20260101T090000)
// or inline (DTSTART=20260101T090000Z;FREQ=DAILY), and UNTIL.
type RRuleExpr struct {
	// DTStart is the anchor's value, "" without one.
	DTStart string
	// TZID is the zone of the anchor, given only on its own
	// line.
	TZID string
	// Parts are the rule's NAME=VALUE parts, DTSTART left out.
	Parts []string
	// prefix is "RRULE:" if the rule line had it.
	prefix string
}

// SplitRRule splits an RRULE expression: one rule line, or a
// DTSTART line and a rule line. Other shapes are an error, as
// for rrule-go.
func SplitRRule(pattern string) (RRuleExpr, error) {
	var e RRuleExpr
	lines := strings.Split(strings.TrimSpace(pattern), "\n")
	for i := range lines {
		lines[i] = strings.TrimSpace(lines[i])
	}

	rule := lines[0]
	switch len(lines) {
	case 1:
	case 2:
		if err := e.readDTStartLine(lines[0]); err != nil {
			return e, err
		}
		rule = lines[1]
	default:
		return e, errors.New("an RRULE is one line, or a DTSTART line and a rule line")
	}

	if strings.HasPrefix(rule, "RRULE:") {
		e.prefix, rule = "RRULE:", rule[len("RRULE:"):]
	}

	for part := range strings.SplitSeq(rule, ";") {
		if v, ok := strings.CutPrefix(part, "DTSTART="); ok {
			if e.DTStart != "" {
				return e, errors.New("DTSTART is given twice")
			}
			e.DTStart = v
			continue
		}

		e.Parts = append(e.Parts, part)
	}

	return e, nil
}

// readDTStartLine reads DTSTART:<value> or
// DTSTART;TZID=<zone>:<value>.
func (e *RRuleExpr) readDTStartLine(line string) error {
	sep := strings.IndexAny(line, ";:")
	if sep <= 0 || !strings.EqualFold(line[:sep], "DTSTART") {
		return errors.New("the first of two RRULE lines must be DTSTART")
	}

	rest := line[sep+1:]
	params, value, zoned := strings.Cut(rest, ":")
	if !zoned {
		e.DTStart = rest
		return nil
	}

	tzid, ok := strings.CutPrefix(params, "TZID=")
	if !ok || tzid == "" || strings.Contains(value, ":") {
		return errors.New("DTSTART takes only a TZID parameter: DTSTART;TZID=<zone>:<time>")
	}

	e.TZID, e.DTStart = tzid, value
	return nil
}

// UTC reports an anchor in UTC: a time ending in Z.
func (e RRuleExpr) UTC() bool {
	return e.TZID == "" && strings.HasSuffix(e.DTStart, "Z")
}

// Floating reports an anchor without a zone: neither a TZID nor
// a Z. rrule-go reads it in UTC.
func (e RRuleExpr) Floating() bool {
	return e.DTStart != "" && e.TZID == "" && !e.UTC()
}

// Until returns the index in Parts and the value of UNTIL, or
// -1.
func (e RRuleExpr) Until() (int, string) {
	for i, part := range e.Parts {
		if v, ok := strings.CutPrefix(part, "UNTIL="); ok {
			return i, v
		}
	}

	return -1, ""
}

// String joins the expression back: an anchor with a TZID on a
// line of its own, any other inline.
func (e RRuleExpr) String() string {
	rule := strings.Join(e.Parts, ";")
	switch {
	case e.TZID != "":
		return "DTSTART;TZID=" + e.TZID + ":" + e.DTStart + "\n" + e.prefix + rule
	case e.DTStart != "":
		return e.prefix + "DTSTART=" + e.DTStart + ";" + rule
	default:
		return e.prefix + rule
	}
}
