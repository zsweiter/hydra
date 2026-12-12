// Command sustain measures hydra-scheduler under a sustained load
// through a real NATS JetStream server: N live interval schedules,
// each firing every PERIOD_S seconds, their starts spread evenly
// over the period, so occurrences come at N/PERIOD_S a second.
//
// It publishes the N definitions (the first occurrences start
// LEAD_S seconds ahead, after the ingest), then consumes for
// MEASURE_S seconds and prints a JSON report: ingest rate,
// occurrences a second against the expected, lateness, and
// occurrences missing or repeated within the measured window. It
// fails (exit status 1) when one is missing or repeated.
//
// Run through scripts/bench-scheduler.sh.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/contract"
)

func envInt(k string, d int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return d
}

func main() {
	n := envInt("N", 1_000_000)
	period := time.Duration(envInt("PERIOD_S", 300)) * time.Second
	lead := time.Duration(envInt("LEAD_S", 300)) * time.Second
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

	// Occurrences leave the stream once delivered (interest
	// retention, no acks): the disk holds only the backlog.
	for _, cfg := range []jetstream.StreamConfig{
		{Name: "SUS", Subjects: []string{"sus.>"}, Retention: jetstream.InterestPolicy, Duplicates: 2 * time.Minute},
		{Name: "SCHEDULES", Subjects: []string{contract.DefinitionSubject("sus.>")}, Retention: jetstream.WorkQueuePolicy, Duplicates: 2 * time.Minute},
	} {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			log.Fatal(err)
		}
	}
	waitUntil(ctx, "the scheduler's consumer", func() bool {
		_, err := js.Consumer(ctx, "SCHEDULES", "hydra-scheduler")
		return err == nil
	})

	t0 := time.Now().Add(lead).Truncate(time.Second)
	from, until := t0, t0.Add(measure)

	var (
		mu       sync.Mutex
		seen     = make(map[string]struct{}, n)
		inWindow int
		dup      int
		early    int // occurrences before t0: a start missed by the ingest
		late     = make([]time.Duration, 0, n)
		perSec   = map[int64]int{}
	)
	stream, err := js.Stream(ctx, "SUS")
	if err != nil {
		log.Fatal(err)
	}
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "sus-app", AckPolicy: jetstream.AckNonePolicy, FilterSubject: "sus.>"})
	if err != nil {
		log.Fatal(err)
	}
	cc, err := cons.Consume(func(m jetstream.Msg) {
		now := time.Now()
		h := m.Headers()
		at, _ := time.Parse(time.RFC3339Nano, h.Get("ce-hydraoccurrence"))
		id := h.Get("ce-id")
		mu.Lock()
		defer mu.Unlock()
		if _, ok := seen[id]; ok {
			dup++
			return
		}
		seen[id] = struct{}{}
		if at.Before(t0) {
			early++
		}
		if !at.Before(from) && at.Before(until) {
			inWindow++
			late = append(late, now.Sub(at))
			perSec[now.Unix()]++
		}
	}, jetstream.PullMaxMessages(8192))
	if err != nil {
		log.Fatal(err)
	}
	defer cc.Stop()

	// Starts spread over one period from t0.
	start := time.Now()
	step := period / time.Duration(n)
	for i := range n {
		s := t0.Add(time.Duration(i) * step).Truncate(time.Millisecond) // stores keep ms
		d := contract.Definition{ID: fmt.Sprintf("s-%d", i), Type: contract.TypeInterval, Rule: "PT" + strconv.Itoa(int(period.Seconds())) + "S", Start: &s}
		eid := "def-" + d.ID
		hs, err := contract.Headers(contract.NATS, contract.Event{ID: eid, Source: "/sustain", Type: "sustain", ContentType: "application/json"}, d)
		if err != nil {
			log.Fatal(err)
		}
		m := nats.NewMsg(contract.DefinitionSubject("sus.tick"))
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
	published := time.Since(start)
	waitUntil(ctx, "the definitions to be stored", func() bool {
		st, err := js.Stream(ctx, "SCHEDULES")
		if err != nil {
			return false
		}
		info, err := st.Info(ctx)
		return err == nil && info.State.Msgs == 0
	})
	ingest := time.Since(start)
	log.Printf("published %d definitions in %v; stored after %v", n, published.Round(time.Millisecond), ingest.Round(time.Millisecond))
	storedLate := time.Now().After(t0)
	if storedLate {
		log.Printf("WARNING: definitions stored after the first were due; raise LEAD_S")
	}

	// Measure, then let the last ones of the window arrive.
	time.Sleep(time.Until(until) + 15*time.Second)

	mu.Lock()
	defer mu.Unlock()
	expected := 0
	for i := range n {
		s := t0.Add(time.Duration(i) * step).Truncate(time.Millisecond)
		for t := s; t.Before(until); t = t.Add(period) {
			expected++
		}
	}
	slices.Sort(late)
	pct := func(p float64) string {
		if len(late) == 0 {
			return "-"
		}
		return late[int(float64(len(late)-1)*p)].Round(time.Millisecond).String()
	}
	// Seconds fully inside the window, past the first one.
	var rates []int
	for s := from.Unix() + 2; s < until.Unix()-1; s++ {
		rates = append(rates, perSec[s])
	}
	slices.Sort(rates)
	rate := func(p float64) int {
		if len(rates) == 0 {
			return 0
		}
		return rates[int(float64(len(rates)-1)*p)]
	}
	report := map[string]any{
		"schedules":           n,
		"period_seconds":      period.Seconds(),
		"ingest_seconds":      ingest.Seconds(),
		"ingest_per_second":   int(float64(n) / ingest.Seconds()),
		"stored_after_due":    storedLate,
		"window_start_unix":   from.Unix(),
		"window_end_unix":     until.Unix(),
		"expected_per_second": float64(n) / period.Seconds(),
		"received_per_second": map[string]int{"min": rate(0), "p50": rate(.5), "max": rate(1)},
		"window_expected":     expected,
		"window_received":     inWindow,
		"window_missing":      expected - inWindow,
		"duplicates":          dup,
		"before_first_due":    early,
		"lateness_p50":        pct(.5),
		"lateness_p90":        pct(.9),
		"lateness_p99":        pct(.99),
		"lateness_max":        pct(1),
	}
	out, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(out))
	if expected != inWindow || dup > 0 {
		log.Printf("FAIL: missing %d, duplicated %d", expected-inWindow, dup)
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
