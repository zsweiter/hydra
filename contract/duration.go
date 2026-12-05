package contract

import (
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
	"time"
)

// ParseDuration reads an ISO 8601 duration with an optional
// sign: "PT30S", "PT1H30M", "P1DT12H", "P2W", "-PT5M", "PT0.5S".
// Years and months are rejected: their length varies, so they
// cannot be an exact duration. A day is 24 hours.
func ParseDuration(s string) (time.Duration, error) {
	orig := s
	neg := false
	switch {
	case strings.HasPrefix(s, "-"):
		neg, s = true, s[1:]
	case strings.HasPrefix(s, "+"):
		s = s[1:]
	}
	s = strings.ToUpper(s)
	if !strings.HasPrefix(s, "P") || len(s) == 1 {
		return 0, fmt.Errorf("%q is not an ISO 8601 duration (e.g. PT30S, -PT5M, P1D)", orig)
	}
	s = s[1:]

	date, clock, hasT := strings.Cut(s, "T")
	if hasT && clock == "" {
		return 0, fmt.Errorf("%q: no time after T", orig)
	}

	// Exact integer arithmetic in nanoseconds: a float loses
	// precision on long durations and wraps past MaxInt64.
	var total uint64
	overflow := false
	addNs := func(v uint64) {
		if total+v < total {
			overflow = true
		}
		total += v
	}

	add := func(part, units string, unit map[byte]time.Duration) error {
		last := -1
		for part != "" {
			i := strings.IndexAny(part, units)
			if i <= 0 {
				return fmt.Errorf("%q: expected a number before a unit in %q", orig, part)
			}
			pos := strings.IndexByte(units, part[i])
			if pos <= last {
				return fmt.Errorf("%q: units out of order", orig)
			}

			last = pos
			num := part[:i]
			whole, frac, hasFrac := strings.Cut(strings.Replace(num, ",", ".", 1), ".")
			if hasFrac && i+1 != len(part) {
				return fmt.Errorf("%q: only the last unit may have a fraction", orig)
			}
			if !digits(whole) || (hasFrac && !digits(frac)) {
				return fmt.Errorf("%q: bad number %q", orig, num)
			}
			u := uint64(unit[part[i]])

			w, err := strconv.ParseUint(whole, 10, 64)
			hi, lo := bits.Mul64(w, u)
			if err != nil || hi != 0 {
				overflow = true
			}

			addNs(lo)
			if hasFrac {
				addNs(fraction(frac, u))
			}

			part = part[i+1:]
		}
		return nil
	}

	if strings.ContainsAny(date, "YM") {
		return 0, fmt.Errorf("%q: years and months are not exact durations; use days (D) or weeks (W)", orig)
	}
	if err := add(date, "WD", map[byte]time.Duration{'W': 7 * 24 * time.Hour, 'D': 24 * time.Hour}); err != nil {
		return 0, err
	}
	if err := add(clock, "HMS", map[byte]time.Duration{'H': time.Hour, 'M': time.Minute, 'S': time.Second}); err != nil {
		return 0, err
	}

	switch {
	case neg && !overflow && total == 1<<63:
		return time.Duration(math.MinInt64), nil
	case overflow || total > math.MaxInt64:
		return 0, fmt.Errorf("%q: duration too long", orig)
	}

	d := time.Duration(total)
	if neg {
		d = -d
	}

	return d, nil
}

// fraction returns 0.<frac> units, in nanoseconds, rounded half
// away from zero.
func fraction(frac string, unit uint64) uint64 {
	if len(frac) > 19 {
		// Rare: exact, with arbitrary precision.
		n, _ := new(big.Int).SetString(frac, 10)
		den := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(len(frac))), nil)
		n.Mul(n, new(big.Int).SetUint64(unit))
		q, r := n.QuoRem(n, den, new(big.Int))
		if r.Lsh(r, 1).Cmp(den) >= 0 {
			q.Add(q, big.NewInt(1))
		}
		return q.Uint64() // < unit: fits
	}
	f, _ := strconv.ParseUint(frac, 10, 64) // at most 19 digits: fits
	den := uint64(1)
	for range len(frac) {
		den *= 10
	}
	hi, lo := bits.Mul64(f, unit)
	q, r := bits.Div64(hi, lo, den) // hi < den, since f < den
	if r >= den-r {
		q++
	}
	return q
}

// digits reports whether s is one or more ASCII digits.
func digits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// FormatDuration writes d as an ISO 8601 duration, e.g.
// "PT1H30M", "-PT5M", "P1DT12H", "PT0.5S".
func FormatDuration(d time.Duration) string {
	if d == 0 {
		return "PT0S"
	}
	var b strings.Builder
	// The magnitude as unsigned, so the most negative duration
	// does not overflow when negated.
	u := uint64(d)
	if d < 0 {
		b.WriteByte('-')
		u = -u
	}
	b.WriteByte('P')

	const day, hour, minute, second = uint64(24 * time.Hour), uint64(time.Hour), uint64(time.Minute), uint64(time.Second)
	if days := u / day; days > 0 {
		b.WriteString(strconv.FormatUint(days, 10))
		b.WriteByte('D')
		u %= day
	}
	if u == 0 {
		return b.String()
	}
	b.WriteByte('T')
	if h := u / hour; h > 0 {
		b.WriteString(strconv.FormatUint(h, 10))
		b.WriteByte('H')
		u %= hour
	}
	if m := u / minute; m > 0 {
		b.WriteString(strconv.FormatUint(m, 10))
		b.WriteByte('M')
		u %= minute
	}
	if u > 0 {
		b.WriteString(strconv.FormatUint(u/second, 10))
		if frac := u % second; frac > 0 {
			f := strings.TrimRight(fmt.Sprintf("%09d", frac), "0")
			b.WriteByte('.')
			b.WriteString(f)
		}
		b.WriteByte('S')
	}

	return b.String()
}
