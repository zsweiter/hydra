package parsers

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/teambition/rrule-go"
)

// MaxRRuleCount caps the COUNT of an RRULE. Counting
// occurrences means walking them from DTSTART, so a huge COUNT
// on a frequent rule is a CPU sink; a schedule's own count
// (recurrencecount, JobSchedule.MaxJobs) has no such cost.
const MaxRRuleCount = 100_000

// RRuleSchedule is a compiled RRULE.
//
// rrule-go computes every occurrence by iterating from DTSTART,
// so on its own Next costs O(occurrences since DTSTART): a
// minutely rule a month old walks 43,000 of them per call. To
// keep Next cheap, the schedule re-anchors itself at a recent
// period that keeps the rule's phase (see checkpoint), and
// iterates from there. Copies share the checkpoint; it is safe
// for concurrent use.
type RRuleSchedule struct {
	rrule *rrule.RRule
	cp    *checkpoint
}

func (s RRuleSchedule) Next(t time.Time) time.Time {
	if s.cp != nil {
		if r, ok := s.cp.ruleFor(t); ok {
			if r == nil {
				// COUNT exhausted before t.
				return time.Time{}
			}
			return after(r, t)
		}
	}

	return after(s.rrule, t)
}

// after asks a copy of r: rrule-go records the rule's length
// in it while iterating, a write that would race between
// goroutines sharing a compiled schedule.
func after(r *rrule.RRule, t time.Time) time.Time {
	c := *r
	return c.After(t, false)
}

type RRuleParser struct {
}

func NewRRuleParser() *RRuleParser {
	return &RRuleParser{}
}

func (p RRuleParser) Parse(pattern string) (Schedule, error) {
	if len(pattern) == 0 {
		return nil, fmt.Errorf("empty spec string")
	}

	r, err := rrule.StrToRRule(pattern)
	if err != nil {
		return nil, err
	}

	if r.OrigOptions.Count > MaxRRuleCount {
		return nil, fmt.Errorf("COUNT %d exceeds %d; limit the schedule's occurrences instead (recurrencecount, MaxJobs)", r.OrigOptions.Count, MaxRRuleCount)
	}

	if err := validateStatic(r.OrigOptions); err != nil {
		return nil, err
	}

	if HasDTStart(pattern) {
		if err := validatePhase(r.OrigOptions, r.GetDTStart()); err != nil {
			return nil, err
		}
	}

	return newRRuleSchedule(r), nil
}

func newRRuleSchedule(r *rrule.RRule) RRuleSchedule {
	return RRuleSchedule{rrule: r, cp: newCheckpoint(r)}
}

// HasDTStart reports whether an RRULE expression carries
// its own DTSTART anchor.
func HasDTStart(pattern string) bool {
	e, err := SplitRRule(pattern)
	if err != nil {
		// A shape rrule-go may still take: keep its anchor.
		return strings.Contains(strings.ToUpper(pattern), "DTSTART")
	}

	return e.DTStart != ""
}

// WithDTStart anchors the rule at dt. Without an anchor,
// rrule-go uses the parse time, which moves on every restart
// and shifts INTERVAL>1 rules.
func (s RRuleSchedule) WithDTStart(dt time.Time) RRuleSchedule {
	r := *s.rrule
	r.DTStart(dt)
	return newRRuleSchedule(&r)
}

// ──────────────────────────────────────────────
//  Re-anchoring
// ──────────────────────────────────────────────

// anchorMargin is how many whole periods before the time asked
// an anchor is placed. Occurrences never belong to a period
// more than one away from their date, so iterating from two
// periods back yields exactly the occurrences of the full rule
// after t.
const anchorMargin = 2

// anchorMinPeriods is how far (in periods) t must be from the
// current anchor before moving it: below that, iterating is
// cheaper than building a new rule.
const anchorMinPeriods = 4

// checkpoint re-anchors an RRULE at a later DTSTART that keeps
// its occurrences.
//
// A rule's occurrences are generated period by period (a year,
// month, week, day, hour, minute or second times INTERVAL),
// counted from DTSTART in wall-clock time, and DTSTART also
// supplies the BYxxx values the rule leaves out. Moving DTSTART
// forward by whole periods, in wall-clock time, with those
// implicit values made explicit, yields the same occurrences
// from the new DTSTART on. With COUNT, the occurrences skipped
// are counted and the new rule keeps the rest.
//
// Rules numbering weeks (BYWEEKNO) are left alone: their year
// periods spill into the neighbouring years.
type checkpoint struct {
	base  rrule.ROption // explicit options, Dtstart the original
	start time.Time     // original DTSTART
	cur   atomic.Pointer[anchor]
}

// anchor is the rule re-anchored k periods after the original
// DTSTART. With COUNT, consumed occurrences fall before it, and
// rule is nil once the count is exhausted.
type anchor struct {
	k        int64
	at       time.Time
	consumed int
	rule     *rrule.RRule
}

func newCheckpoint(r *rrule.RRule) *checkpoint {
	o := r.OrigOptions
	if len(o.Byweekno) > 0 || o.Freq < rrule.YEARLY || o.Freq > rrule.SECONDLY {
		return nil
	}

	start := r.GetDTStart() // truncated to the second, with its zone
	base := o
	base.Dtstart = start
	if base.Interval < 1 {
		base.Interval = 1
	}

	// The BYxxx values rrule-go derives from DTSTART (see
	// buildRRule), made explicit so moving DTSTART keeps them.
	if len(o.Byyearday) == 0 && len(o.Bymonthday) == 0 && len(o.Byweekday) == 0 && len(o.Byeaster) == 0 {
		switch o.Freq {
		case rrule.YEARLY:
			if len(o.Bymonth) == 0 {
				base.Bymonth = []int{int(start.Month())}
			}
			base.Bymonthday = []int{start.Day()}
		case rrule.MONTHLY:
			base.Bymonthday = []int{start.Day()}
		case rrule.WEEKLY:
			base.Byweekday = []rrule.Weekday{weekdays[(int(start.Weekday())+6)%7]}
		}
	}

	if len(o.Byhour) == 0 && o.Freq < rrule.HOURLY {
		base.Byhour = []int{start.Hour()}
	}

	if len(o.Byminute) == 0 && o.Freq < rrule.MINUTELY {
		base.Byminute = []int{start.Minute()}
	}

	if len(o.Bysecond) == 0 && o.Freq < rrule.SECONDLY {
		base.Bysecond = []int{start.Second()}
	}

	cp := &checkpoint{base: base, start: start}
	cp.cur.Store(&anchor{at: start, rule: r})
	return cp
}

var weekdays = [7]rrule.Weekday{rrule.MO, rrule.TU, rrule.WE, rrule.TH, rrule.FR, rrule.SA, rrule.SU}

// ruleFor returns the rule to ask for the first occurrence
// after t, and false when the original rule should be used.
// A nil rule with true means COUNT ran out before t.
func (c *checkpoint) ruleFor(t time.Time) (*rrule.RRule, bool) {
	k := c.periodsBefore(t) - anchorMargin
	cur := c.cur.Load()
	switch {
	case k < cur.k:
		// Earlier than the anchor (a call for an older time).
		// Without COUNT an anchor costs nothing to rebuild;
		// with it, the original rule counts from the start.
		if c.base.Count > 0 || k < anchorMinPeriods {
			return nil, false
		}
		a, ok := c.advance(&anchor{}, k)
		if !ok {
			return nil, false
		}
		return a.rule, true

	case k-cur.k < anchorMinPeriods:
		if cur.k == 0 {
			return nil, false
		}
		return cur.rule, true
	}

	next, ok := c.advance(cur, k)
	if !ok {
		return nil, false
	}
	c.cur.CompareAndSwap(cur, next)
	return next.rule, true
}

// advance moves an anchor forward to k periods after the
// original DTSTART.
func (c *checkpoint) advance(cur *anchor, k int64) (*anchor, bool) {
	at, ok := c.periodStart(k)
	if !ok {
		return nil, false
	}
	next := &anchor{k: k, at: at, consumed: cur.consumed}

	if c.base.Count > 0 {
		if cur.rule == nil {
			return next, true // already exhausted
		}
		// Count what the current anchor yields before the new one.
		walk := *cur.rule // see after
		it := walk.Iterator()
		for {
			occ, more := it()
			if !more {
				next.consumed = c.base.Count
				return next, true
			}
			if !occ.Before(at) {
				break
			}
			next.consumed++
		}
		if next.consumed >= c.base.Count {
			return next, true
		}
	}

	opt := c.base
	opt.Dtstart = at
	if opt.Count > 0 {
		opt.Count -= next.consumed
	}
	r, err := rrule.NewRRule(opt)
	if err != nil {
		return nil, false
	}
	next.rule = r
	return next, true
}

// periodsBefore returns how many whole periods of the rule
// separate the original DTSTART from t, in wall-clock time.
func (c *checkpoint) periodsBefore(t time.Time) int64 {
	if !t.After(c.start) {
		return 0
	}

	t = t.In(c.start.Location())
	n := int64(c.base.Interval)
	switch c.base.Freq {
	case rrule.YEARLY:
		return int64(t.Year()-c.start.Year()) / n
	case rrule.MONTHLY:
		return (int64(t.Year()-c.start.Year())*12 + int64(t.Month()-c.start.Month())) / n
	}

	unit := c.unit()
	return int64(wallClock(t).Sub(wallClock(c.start))/unit) / n
}

// periodStart returns the DTSTART k periods after the original,
// in wall-clock time, and false if it cannot be represented.
func (c *checkpoint) periodStart(k int64) (time.Time, bool) {
	s := c.start
	n := k * int64(c.base.Interval)
	h, m, sec := s.Clock()
	switch c.base.Freq {
	case rrule.YEARLY:
		return time.Date(s.Year()+int(n), time.January, 1, h, m, sec, 0, s.Location()), true
	case rrule.MONTHLY:
		return time.Date(s.Year(), s.Month()+time.Month(n), 1, h, m, sec, 0, s.Location()), true
	}

	unit := c.unit()
	if n > int64(1<<62)/int64(unit) {
		return time.Time{}, false
	}
	w := wallClock(s).Add(time.Duration(n) * unit)
	return time.Date(w.Year(), w.Month(), w.Day(), w.Hour(), w.Minute(), w.Second(), 0, s.Location()), true
}

func (c *checkpoint) unit() time.Duration {
	switch c.base.Freq {
	case rrule.WEEKLY:
		return 7 * 24 * time.Hour
	case rrule.DAILY:
		return 24 * time.Hour
	case rrule.HOURLY:
		return time.Hour
	case rrule.MINUTELY:
		return time.Minute
	default:
		return time.Second
	}
}

// wallClock returns t's wall-clock reading as a UTC time, so
// differences ignore daylight-saving shifts, as rrule-go's own
// arithmetic does.
func wallClock(t time.Time) time.Time {
	y, mo, d := t.Date()
	h, mi, s := t.Clock()
	return time.Date(y, mo, d, h, mi, s, 0, time.UTC)
}

// ──────────────────────────────────────────────
//  Feasibility
// ──────────────────────────────────────────────

// rrule-go only stops looking for the next occurrence at year
// 9999, so a rule that can never match (BYSETPOS beyond its
// period, February 30, an INTERVAL that never lands on BYHOUR)
// spins for that long: one definition would take a core. Such
// rules are rejected instead.

// Validate reports whether the rule can produce occurrences
// from its DTSTART on, as far as that can be decided without
// iterating it.
func (s RRuleSchedule) Validate() error {
	o := s.rrule.OrigOptions
	if err := validateStatic(o); err != nil {
		return err
	}
	return validatePhase(o, s.rrule.GetDTStart())
}

// validateStatic checks what does not depend on DTSTART.
func validateStatic(o rrule.ROption) error {
	if len(o.Bysetpos) > 0 {
		max := maxSetSize(o)
		ok := false
		for _, p := range o.Bysetpos {
			if p != 0 && abs(p) <= max {
				ok = true
				break
			}
		}
		if !ok {
			return fmt.Errorf("BYSETPOS %v never matches: a %s period holds at most %d occurrences", o.Bysetpos, o.Freq, max)
		}
	}

	if len(o.Bymonthday) > 0 && len(o.Byyearday) == 0 && len(o.Byweekno) == 0 {
		months := o.Bymonth
		if len(months) == 0 {
			months = []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
		}
		ok := false
		for _, m := range months {
			days := [...]int{31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}[(m-1+12)%12]
			for _, d := range o.Bymonthday {
				if d != 0 && abs(d) <= days {
					ok = true
				}
			}
		}
		if !ok {
			return fmt.Errorf("BYMONTHDAY %v never falls in BYMONTH %v", o.Bymonthday, o.Bymonth)
		}
	}
	return nil
}

// maxSetSize is the most occurrences one period of the rule can
// hold, the bound of BYSETPOS.
func maxSetSize(o rrule.ROption) int {
	n := func(v []int) int { return max(len(v), 1) }
	// Days per period: an upper bound, never below the real
	// count.
	var plain [7]bool
	nPlain, nNth := 0, 0
	for _, wd := range o.Byweekday {
		if wd.N() == 0 {
			if !plain[wd.Day()] {
				plain[wd.Day()], nPlain = true, nPlain+1
			}
		} else {
			nNth++
		}
	}
	days := 1
	switch o.Freq {
	case rrule.YEARLY:
		days = 366
	case rrule.MONTHLY:
		switch {
		case len(o.Bymonthday) > 0 && len(o.Byweekday) == 0:
			days = len(o.Bymonthday)
		case len(o.Byweekday) > 0 && len(o.Bymonthday) == 0 && len(o.Byyearday) == 0:
			days = 5*nPlain + nNth
		default:
			days = 31
		}
	case rrule.WEEKLY:
		days = 7
		if nPlain > 0 {
			days = nPlain
		} else if len(o.Byweekday) == 0 && len(o.Bymonthday) == 0 && len(o.Byyearday) == 0 && len(o.Byeaster) == 0 {
			days = 1 // DTSTART's weekday
		}
	}
	times := 1
	switch {
	case o.Freq < rrule.HOURLY:
		times = n(o.Byhour) * n(o.Byminute) * n(o.Bysecond)
	case o.Freq == rrule.HOURLY:
		times = n(o.Byminute) * n(o.Bysecond)
	case o.Freq == rrule.MINUTELY:
		times = n(o.Bysecond)
	}
	return days * times
}

// validatePhase checks that INTERVAL steps, counted from
// DTSTART, can land on the hours, minutes, seconds, weekdays
// or months the rule asks for. A DAILY or shorter rule steps
// through a day (or a week, with BYDAY) in wall-clock units,
// so it only ever reaches the positions congruent to DTSTART's
// modulo gcd(INTERVAL, positions); MONTHLY steps through the
// months of a year likewise.
func validatePhase(o rrule.ROption, start time.Time) error {
	n := max(o.Interval, 1)
	if n == 1 {
		return nil
	}

	if o.Freq == rrule.MONTHLY && len(o.Bymonth) > 0 {
		g := gcd(n, 12)
		m0 := int(start.Month()) - 1
		for _, m := range o.Bymonth {
			if ((m-1)-m0)%g == 0 {
				return nil
			}
		}
		return fmt.Errorf("INTERVAL=%d from %s never reaches BYMONTH %v", n, start.Month(), o.Bymonth)
	}

	var perDay int
	switch o.Freq {
	case rrule.DAILY:
		perDay = 1
	case rrule.HOURLY:
		perDay = 24
	case rrule.MINUTELY:
		perDay = 24 * 60
	case rrule.SECONDLY:
		perDay = 24 * 60 * 60
	default:
		return nil
	}

	var weekdays [7]bool // Monday first
	byDay := false
	for _, wd := range o.Byweekday {
		if wd.N() == 0 {
			weekdays[wd.Day()] = true
			byDay = true
		}
	}
	if !byDay && o.Freq == rrule.DAILY {
		return nil
	}
	cycle := perDay
	if byDay {
		cycle *= 7
	}

	has := func(set []int, v int) bool { return len(set) == 0 || slices.Contains(set, v) }
	h0, mi0, s0 := start.Clock()
	day0 := (int(start.Weekday()) + 6) % 7
	pos0 := h0*perDay/24 + mi0*perDay/(24*60) + s0*perDay/(24*60*60)
	if byDay {
		pos0 += day0 * perDay
	}
	g := gcd(n, cycle)
	for p := ((pos0 % g) + g) % g; p < cycle; p += g {
		day, i := p/perDay, p%perDay
		if byDay && !weekdays[day] {
			continue
		}
		switch o.Freq {
		case rrule.HOURLY:
			if !has(o.Byhour, i) {
				continue
			}
		case rrule.MINUTELY:
			if !has(o.Byhour, i/60) || !has(o.Byminute, i%60) {
				continue
			}
		case rrule.SECONDLY:
			if !has(o.Byhour, i/3600) || !has(o.Byminute, i/60%60) || !has(o.Bysecond, i%60) {
				continue
			}
		}
		return nil
	}
	return fmt.Errorf("INTERVAL=%d from DTSTART %s never lands on the BYDAY/BYHOUR/BYMINUTE/BYSECOND values", n, start.Format(time.RFC3339))
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}
