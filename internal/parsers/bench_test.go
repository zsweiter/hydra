package parsers

import (
	"testing"
	"time"
)

// ──────────────────────────────────────────────
//  Cron Parser Benchmarks
// ──────────────────────────────────────────────

func BenchmarkCronParse(b *testing.B) {
	p := NewCronParser(Minute | Hour | Dom | Month | Dow)
	for b.Loop() {
		_, err := p.Parse("*/30 * * * *")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCronNext(b *testing.B) {
	p := NewCronParser(Minute | Hour | Dom | Month | Dow)
	sched, err := p.Parse("*/30 * * * *")
	if err != nil {
		b.Fatal(err)
	}
	base := time.Now()
	for b.Loop() {
		sched.Next(base)
	}
}

func BenchmarkCronComplexParse(b *testing.B) {
	p := NewCronParser(Minute | Hour | Dom | Month | Dow)
	for b.Loop() {
		_, err := p.Parse("0 0 1 1,4,7,10 *")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCronDescriptorParse(b *testing.B) {
	p := NewCronParser(Minute | Hour | Dom | Month | Dow | Descriptor)
	for b.Loop() {
		_, err := p.Parse("@daily")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCronWithSecondsParse(b *testing.B) {
	p := NewCronParser(Second | Minute | Hour | Dom | Month | Dow)
	for b.Loop() {
		_, err := p.Parse("30 */5 * * * *")
		if err != nil {
			b.Fatal(err)
		}
	}
}

// ──────────────────────────────────────────────
//  RRULE Parser Benchmarks
// ──────────────────────────────────────────────

func BenchmarkRRuleDailyParse(b *testing.B) {
	p := NewRRuleParser()
	for b.Loop() {
		_, err := p.Parse("FREQ=DAILY")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRRuleDailyNext(b *testing.B) {
	p := NewRRuleParser()
	sched, err := p.Parse("FREQ=DAILY")
	if err != nil {
		b.Fatal(err)
	}
	base := time.Now()
	for b.Loop() {
		sched.Next(base)
	}
}

func BenchmarkRRuleComplexParse(b *testing.B) {
	p := NewRRuleParser()
	for b.Loop() {
		_, err := p.Parse("FREQ=WEEKLY;BYDAY=MO,WE,FR;INTERVAL=2")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRRuleComplexNext(b *testing.B) {
	p := NewRRuleParser()
	sched, err := p.Parse("FREQ=WEEKLY;BYDAY=MO,WE,FR")
	if err != nil {
		b.Fatal(err)
	}
	base := time.Now()
	for b.Loop() {
		sched.Next(base)
	}
}

// ──────────────────────────────────────────────
//  Unified Schedule Parser Benchmarks
// ──────────────────────────────────────────────

func BenchmarkScheduleParserCron(b *testing.B) {
	p := NewScheduleParser()
	for b.Loop() {
		_, err := p.Parse(RecurrenceCron, "0 * * * *")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkScheduleParserRRule(b *testing.B) {
	p := NewScheduleParser()
	for b.Loop() {
		_, err := p.Parse(RecurrenceRrule, "FREQ=DAILY")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkScheduleParserCronNext(b *testing.B) {
	p := NewScheduleParser()
	sched, err := p.Parse(RecurrenceCron, "*/30 * * * *")
	if err != nil {
		b.Fatal(err)
	}
	base := time.Now()
	for b.Loop() {
		sched.Next(base)
	}
}

func BenchmarkScheduleParserRRuleNext(b *testing.B) {
	p := NewScheduleParser()
	sched, err := p.Parse(RecurrenceRrule, "FREQ=DAILY")
	if err != nil {
		b.Fatal(err)
	}
	base := time.Now()
	for b.Loop() {
		sched.Next(base)
	}
}

func BenchmarkCronEveryParse(b *testing.B) {
	parser := NewCronParser(Minute | Hour | Dom | Month | Dow | Descriptor)
	for b.Loop() {
		_, err := parser.Parse("@every 5m")
		if err != nil {
			b.Fatalf("Failed to parse: %v", err)
		}
	}
}

func BenchmarkCronTimezoneParse(b *testing.B) {
	parser := NewCronParser(Minute | Hour | Dom | Month | Dow)
	for b.Loop() {
		_, err := parser.Parse("CRON_TZ=America/New_York 0 0 * * *")
		if err != nil {
			b.Fatalf("Failed to parse: %v", err)
		}
	}
}

func BenchmarkCronRangeParse(b *testing.B) {
	parser := NewCronParser(Minute | Hour | Dom | Month | Dow)
	for b.Loop() {
		_, err := parser.Parse("0-30 9-17 * * 1-5")
		if err != nil {
			b.Fatalf("Failed to parse: %v", err)
		}
	}
}

func BenchmarkCronNamedMonthsParse(b *testing.B) {
	parser := NewCronParser(Minute | Hour | Dom | Month | Dow)
	for b.Loop() {
		_, err := parser.Parse("0 0 1 jan,jun *")
		if err != nil {
			b.Fatalf("Failed to parse: %v", err)
		}
	}
}

func BenchmarkRRuleMonthlyParse(b *testing.B) {
	parser := NewRRuleParser()
	for b.Loop() {
		_, err := parser.Parse("FREQ=MONTHLY;BYMONTHDAY=15")
		if err != nil {
			b.Fatalf("Failed to parse: %v", err)
		}
	}
}

func BenchmarkRRuleYearlyParse(b *testing.B) {
	parser := NewRRuleParser()
	for b.Loop() {
		_, err := parser.Parse("FREQ=YEARLY;BYMONTH=6;BYMONTHDAY=15")
		if err != nil {
			b.Fatalf("Failed to parse: %v", err)
		}
	}
}

func BenchmarkRRuleCountParse(b *testing.B) {
	parser := NewRRuleParser()
	for b.Loop() {
		_, err := parser.Parse("FREQ=DAILY;INTERVAL=3;COUNT=10")
		if err != nil {
			b.Fatalf("Failed to parse: %v", err)
		}
	}
}

// BenchmarkRRuleNextOldStart is the cost of Next for rules
// whose DTSTART lies far in the past: without re-anchoring,
// rrule-go walks every occurrence since DTSTART on each call.
func BenchmarkRRuleNextOldStart(b *testing.B) {
	for _, tc := range []struct {
		name, rule string
		age        time.Duration
	}{
		{"daily-1y", "FREQ=DAILY", 365 * 24 * time.Hour},
		{"hourly-1y", "FREQ=HOURLY", 365 * 24 * time.Hour},
		{"minutely-30d", "FREQ=MINUTELY", 30 * 24 * time.Hour},
		{"secondly-1d", "FREQ=SECONDLY", 24 * time.Hour},
		{"minutely-count-30d", "FREQ=MINUTELY;COUNT=90000", 30 * 24 * time.Hour},
	} {
		b.Run(tc.name, func(b *testing.B) {
			p, err := NewRRuleParser().Parse(tc.rule)
			if err != nil {
				b.Fatal(err)
			}
			now := time.Now()
			s := p.(RRuleSchedule).WithDTStart(now.Add(-tc.age))
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				i++
				s.Next(now.Add(time.Duration(i) * time.Second))
			}
		})
	}
}
