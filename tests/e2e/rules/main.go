// Command rules measures the calendar rules of hydra-scheduler
// under load through a real NATS JetStream server: N schedules,
// half cron and half RRULE, every minute, in zones of whole,
// half and three-quarter hour offsets, with and without daylight
// saving, spread over the minute so occurrences come at N/60 a
// second:
//
//   - cron "* * * * *" with an offset of i%60 seconds (the
//     offset attribute moves each occurrence);
//   - RRULE "FREQ=MINUTELY;BYSECOND=s", s = i%60, half of them
//     anchored with a floating DTSTART read in their zone.
//
// Every occurrence received is checked against the instant it
// must have, computed here with Go's time package (not hydra's
// parsers): on its second, in the measured window, once, and
// how late it arrived against when it was due (for cron, its
// nominal time in hydraoccurrence plus the offset). It
// prints a JSON report and fails (exit status 1) when one is
// missing, misplaced or repeated.
//
// Run through scripts/bench-scheduler.sh (BENCH_MODES=rules).
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/contract"
)

var zones = []string{
	"UTC", "America/Santiago", "America/New_York", "Europe/Madrid",
	"Asia/Kolkata", "Pacific/Chatham", "Australia/Lord_Howe", "Pacific/Easter",
}

func envInt(k string, d int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return d
}

// second is the second of the minute schedule i fires on.
func second(i int) int { return (i * 7) % 60 }

func main() {
	n := envInt("N", 200_000)
	lead := time.Duration(envInt("LEAD_S", 120)) * time.Second
	measure := time.Duration(envInt("MEASURE_S", 300)) * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), lead+measure+10*time.Minute)
	defer cancel()

	nc, err := nats.Connect(os.Getenv("NATS_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := nc.Drain(); err != nil {
			log.Print(err)
		}
	}()
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(4096))
	if err != nil {
		log.Fatal(err)
	}
	for _, cfg := range []jetstream.StreamConfig{
		{Name: "RULES", Subjects: []string{"rules.>"}, Retention: jetstream.InterestPolicy, Duplicates: 2 * time.Minute},
		{Name: "SCHEDULES", Subjects: []string{contract.DefinitionSubject("rules.>")}, Retention: jetstream.WorkQueuePolicy, Duplicates: 2 * time.Minute},
	} {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			log.Fatal(err)
		}
	}
	waitUntil(ctx, "the scheduler's consumer", func() bool {
		_, err := js.Consumer(ctx, "SCHEDULES", "hydra-scheduler")
		return err == nil
	})

	from := time.Now().Add(lead).Truncate(time.Minute).Add(time.Minute)
	until := from.Add(measure)

	type key struct {
		i  int
		at int64
	}
	var (
		mu         sync.Mutex
		ids        = make(map[string]struct{}, n*int(measure/time.Minute+3))
		got        = make(map[key]struct{}, n*int(measure/time.Minute))
		late       []time.Duration
		dupIDs     int
		dupOcc     int
		misplaced  int
		examples   []string
		wrongZone  int
		perKind    = map[string]int{}
		occurrence = map[string]int{} // UTC "Z" or not
	)
	stream, err := js.Stream(ctx, "RULES")
	if err != nil {
		log.Fatal(err)
	}
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "rules-app", AckPolicy: jetstream.AckNonePolicy, FilterSubject: "rules.>"})
	if err != nil {
		log.Fatal(err)
	}
	cc, err := cons.Consume(func(m jetstream.Msg) {
		now := time.Now()
		h := m.Headers()
		raw := h.Get("ce-hydraoccurrence")
		at, _ := time.Parse(time.RFC3339Nano, raw)
		sched := h.Get("ce-hydraschedule")
		kind, num, _ := strings.Cut(sched, "-")
		i, _ := strconv.Atoi(num)
		id := h.Get("ce-id")

		mu.Lock()
		defer mu.Unlock()
		if strings.HasSuffix(raw, "Z") {
			occurrence["utc"]++
		} else {
			occurrence["not_utc"]++
		}
		if _, ok := ids[id]; ok {
			dupIDs++
			return
		}
		ids[id] = struct{}{}
		// hydraoccurrence is the nominal time, without the
		// offset: a cron fires at :00 local, plus its offset.
		want, due := second(i), at
		if kind == "cron" {
			want, due = 0, at.Add(time.Duration(second(i))*time.Second)
		}
		if due.Before(from) || !due.Before(until) {
			return
		}
		// Every zone here is a whole number of minutes from
		// UTC: second s of a local minute is second s in UTC.
		if at.Second() != want || at.Nanosecond() != 0 {
			misplaced++
			if len(examples) < 5 {
				examples = append(examples, fmt.Sprintf("%s at %s, want second %d", sched, raw, want))
			}
			return
		}
		if m.Subject() != "rules."+kind+"."+strings.ReplaceAll(zones[i%len(zones)], "/", "_") {
			wrongZone++
		}
		k := key{i: i, at: due.Unix()}
		if kind == "rrule" {
			k.i = -1 - i
		}
		if _, ok := got[k]; ok {
			dupOcc++
			return
		}
		got[k] = struct{}{}
		perKind[kind]++
		late = append(late, now.Sub(due))
	}, jetstream.PullMaxMessages(8192))
	if err != nil {
		log.Fatal(err)
	}
	defer cc.Stop()

	start := time.Now()
	for i := range n {
		zone := zones[i%len(zones)]
		subject := strings.ReplaceAll(zone, "/", "_")
		var d contract.Definition
		if i%2 == 0 {
			// Fires at :00 of every local minute, moved by the
			// offset to its second.
			d = contract.Definition{ID: fmt.Sprintf("cron-%d", i), Type: contract.TypeCron, Rule: "* * * * *",
				Timezone: zone, Offset: time.Duration(second(i)) * time.Second}
			subject = "rules.cron." + subject
		} else {
			rule := "FREQ=MINUTELY;BYSECOND=" + strconv.Itoa(second(i))
			if i%4 == 1 {
				// A floating DTSTART: read in the zone.
				loc, _ := time.LoadLocation(zone)
				rule = "DTSTART=" + time.Now().In(loc).Add(-time.Hour).Format("20060102T150405") + ";" + rule
			}
			d = contract.Definition{ID: fmt.Sprintf("rrule-%d", i), Type: contract.TypeRRule, Rule: rule, Timezone: zone}
			subject = "rules.rrule." + subject
		}
		eid := "def-" + d.ID
		hs, err := contract.Headers(contract.NATS, contract.Event{ID: eid, Source: "/rules", Type: "rules", ContentType: "application/json"}, d)
		if err != nil {
			log.Fatal(err)
		}
		m := nats.NewMsg(contract.DefinitionSubject(subject))
		m.Data = []byte(`{"n":1}`)
		for k, v := range hs {
			m.Header.Set(k, v)
		}
		if _, err := js.PublishMsgAsync(m, jetstream.WithMsgID(eid)); err != nil {
			log.Fatal(err)
		}
		if i%4000 == 0 {
			<-js.PublishAsyncComplete()
		}
	}
	<-js.PublishAsyncComplete()
	waitUntil(ctx, "the definitions to be stored", func() bool {
		st, err := js.Stream(ctx, "SCHEDULES")
		if err != nil {
			return false
		}
		info, err := st.Info(ctx)
		return err == nil && info.State.Msgs == 0
	})
	ingest := time.Since(start)
	log.Printf("%d definitions stored after %v", n, ingest.Round(time.Millisecond))
	storedLate := time.Now().After(from)
	if storedLate {
		log.Printf("WARNING: stored after the window began; raise LEAD_S")
	}

	time.Sleep(time.Until(until) + 15*time.Second)

	mu.Lock()
	defer mu.Unlock()
	// Each schedule fires once a minute: measure/minute times in
	// the window, the window starting on a minute.
	expected := n * int(measure/time.Minute)
	slices.Sort(late)
	pct := func(p float64) string {
		if len(late) == 0 {
			return "-"
		}
		return late[int(float64(len(late)-1)*p)].Round(time.Millisecond).String()
	}
	report := map[string]any{
		"schedules":            n,
		"zones":                zones,
		"ingest_seconds":       ingest.Seconds(),
		"ingest_per_second":    int(float64(n) / ingest.Seconds()),
		"stored_after_window":  storedLate,
		"expected_per_second":  float64(n) / 60,
		"window_start_unix":    from.Unix(),
		"window_end_unix":      until.Unix(),
		"window_expected":      expected,
		"window_received":      len(got),
		"window_missing":       expected - len(got),
		"by_kind":              perKind,
		"misplaced":            misplaced,
		"misplaced_examples":   examples,
		"duplicate_ids":        dupIDs,
		"duplicate_occurrence": dupOcc,
		"wrong_subject":        wrongZone,
		"hydraoccurrence":      occurrence,
		"lateness_p50":         pct(.5),
		"lateness_p90":         pct(.9),
		"lateness_p99":         pct(.99),
		"lateness_max":         pct(1),
	}
	out, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(out))
	if expected != len(got) || misplaced > 0 || dupIDs > 0 || dupOcc > 0 || wrongZone > 0 || occurrence["not_utc"] > 0 {
		log.Printf("FAIL: missing %d, misplaced %d, duplicate ids %d, duplicate occurrences %d", expected-len(got), misplaced, dupIDs, dupOcc)
		os.Exit(1)
	}
	log.Print("PASS")
}

func waitUntil(ctx context.Context, what string, ok func() bool) {
	for !ok() {
		select {
		case <-ctx.Done():
			log.Fatalf("timed out waiting for %s", what)
		case <-time.After(200 * time.Millisecond):
		}
	}
}
