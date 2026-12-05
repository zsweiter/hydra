package contract

import (
	"math/big"
	"strings"
	"testing"
	"time"
)

// refDuration is a slow, obviously exact ParseDuration for the
// inputs ParseDuration accepts: the sum of every number times
// its unit, rounded half away from zero.
func refDuration(s string) *big.Int {
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimLeft(s, "+-")
	s = strings.ToUpper(s)[1:]
	units := map[byte]int64{'W': int64(7 * 24 * time.Hour), 'D': int64(24 * time.Hour)}
	clock := map[byte]int64{'H': int64(time.Hour), 'M': int64(time.Minute), 'S': int64(time.Second)}
	total := new(big.Rat)
	inClock := false
	num := ""
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == 'T':
			inClock = true
		case c >= '0' && c <= '9' || c == '.' || c == ',':
			if c == ',' {
				c = '.'
			}
			num += string(c)
		default:
			u := units[c]
			if inClock {
				u = clock[c]
			}
			r, _ := new(big.Rat).SetString(num)
			total.Add(total, r.Mul(r, new(big.Rat).SetInt64(u)))
			num = ""
		}
	}
	q, r := new(big.Int).QuoRem(total.Num(), total.Denom(), new(big.Int))
	if r.Lsh(r, 1).Cmp(total.Denom()) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	if neg {
		q.Neg(q)
	}
	return q
}

func FuzzParseDurationExact(f *testing.F) {
	for _, s := range []string{"PT1.5S", "P1DT0.0000000005S", "PT0.123456789012345678901234567S", "-PT9223372036.854775808S", "P2W", "PT1H0,5M"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d, err := ParseDuration(s)
		if err != nil {
			return
		}
		if want := refDuration(s); want.Cmp(big.NewInt(int64(d))) != 0 {
			t.Fatalf("%q: got %d, want %s", s, d, want)
		}
	})
}
