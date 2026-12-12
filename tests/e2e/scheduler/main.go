// Command e2e drives hydra-scheduler end to end through a real
// NATS JetStream server and checks what consumers receive. It
// knows hydra only through the wire contract.
//
// It publishes, as fast as JetStream takes them:
//
//   - PEAK "once" definitions all due at the same instant,
//     LEAD_S seconds ahead (a peak of reminders);
//   - LOOP interval definitions, every second, COUNT 5;
//   - cancels for the first CANCEL of those, right after.
//
// It then consumes the occurrences and fails (exit status 1)
// unless every peak occurrence arrived exactly once, every loop
// fired exactly 5 times, no cancelled loop fired more than 5,
// and no event id was seen twice. It prints a JSON report:
// ingest rate, how long the peak took, delivery lateness.
//
// With KILL_PID set, it kills that process (SIGKILL) when the
// peak is due, to check another instance takes over.
//
// Run through scripts/e2e.sh (make e2e).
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
	"syscall"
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

type received struct {
	n    int
	late []time.Duration
}

func main() {
	peak, loops, cancels := envInt("PEAK", 20000), envInt("LOOP", 2000), envInt("CANCEL", 500)
	lead := time.Duration(envInt("LEAD_S", 40)) * time.Second
	settle := time.Duration(envInt("SETTLE_S", 8)) * time.Second
	maxWait := time.Duration(envInt("MAX_WAIT_S", 90)) * time.Second
	killPID := envInt("KILL_PID", 0)

	ctx, cancel := context.WithTimeout(context.Background(), lead+maxWait+5*time.Minute)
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
	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}

	// The application owns the streams; the duplicate window
	// drops an occurrence published twice.
	for _, cfg := range []jetstream.StreamConfig{
		{Name: "E2E", Subjects: []string{"e2e.>"}, Duplicates: 2 * time.Minute},
		{Name: "SCHEDULES", Subjects: []string{contract.DefinitionSubject("e2e.>")}, Retention: jetstream.WorkQueuePolicy, Duplicates: 2 * time.Minute},
	} {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			log.Fatal(err)
		}
	}
	waitUntil(ctx, "the scheduler's consumer", func() bool {
		_, err := js.Consumer(ctx, "SCHEDULES", "hydra-scheduler")
		return err == nil
	})

	var mu sync.Mutex
	got := map[string]*received{}
	seen := map[string]bool{}
	total, dupIDs := 0, 0
	stream, err := js.Stream(ctx, "E2E")
	if err != nil {
		log.Fatal(err)
	}
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "e2e-app", AckPolicy: jetstream.AckNonePolicy, FilterSubject: "e2e.>"})
	if err != nil {
		log.Fatal(err)
	}
	cc, err := cons.Consume(func(m jetstream.Msg) {
		now := time.Now()
		h := m.Headers()
		at, _ := time.Parse(time.RFC3339Nano, h.Get("ce-hydraoccurrence"))
		mu.Lock()
		defer mu.Unlock()
		total++
		if id := h.Get("ce-id"); seen[id] {
			dupIDs++
		} else {
			seen[id] = true
		}
		r := got[h.Get("ce-hydraschedule")]
		if r == nil {
			r = &received{}
			got[h.Get("ce-hydraschedule")] = r
		}
		r.n++
		r.late = append(r.late, now.Sub(at))
	}, jetstream.PullMaxMessages(4096))
	if err != nil {
		log.Fatal(err)
	}
	defer cc.Stop()

	due := time.Now().Add(lead).Truncate(time.Second)
	n := 0
	publish := func(subject string, d contract.Definition) {
		n++
		eid := fmt.Sprintf("%s-%s-%d", d.Action, d.ID, n)
		hs, err := contract.Headers(contract.NATS, contract.Event{ID: eid, Source: "/e2e", Type: "e2e", ContentType: "application/json"}, d)
		if err != nil {
			log.Fatal(err)
		}
		m := nats.NewMsg(contract.DefinitionSubject(subject))
		m.Data = []byte(`{"e2e":true}`)
		for k, v := range hs {
			m.Header.Set(k, v)
		}
		if _, err := js.PublishMsgAsync(m, jetstream.WithMsgID(eid)); err != nil {
			log.Fatal(err)
		}
		if n%2000 == 0 {
			<-js.PublishAsyncComplete()
		}
	}

	start := time.Now()
	for i := range peak {
		publish("e2e.peak", contract.Definition{ID: fmt.Sprintf("p-%d", i), Type: contract.TypeOnce, Rule: due.Format(time.RFC3339)})
	}
	for i := range loops {
		publish("e2e.loop", contract.Definition{ID: fmt.Sprintf("l-%d", i), Type: contract.TypeInterval, Rule: "PT1S", Count: 5})
	}
	for i := range cancels {
		publish("e2e.loop", contract.Definition{Action: contract.ActionCancel, ID: fmt.Sprintf("l-%d", i)})
	}
	<-js.PublishAsyncComplete()
	published := time.Since(start)

	// SCHEDULES is a work queue: a definition leaves it once
	// stored and acknowledged.
	waitUntil(ctx, "the definitions to be stored", func() bool {
		info, err := js.Stream(ctx, "SCHEDULES")
		if err != nil {
			return false
		}
		st, err := info.Info(ctx)
		return err == nil && st.State.Msgs == 0
	})
	ingest := time.Since(start)
	definitions := peak + loops + cancels
	log.Printf("published %d definitions in %v; stored after %v", definitions, published.Round(time.Millisecond), ingest.Round(time.Millisecond))
	if time.Now().After(due) {
		log.Printf("WARNING: definitions stored after the peak was due; raise LEAD_S")
	}

	if killPID > 0 {
		time.Sleep(time.Until(due) + 300*time.Millisecond)
		log.Printf("killing instance %d during the peak", killPID)
		if err := syscall.Kill(killPID, syscall.SIGKILL); err != nil {
			log.Printf("kill %d: %v", killPID, err)
		}
	}

	peakCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		c := 0
		for i := range peak {
			if r := got[fmt.Sprintf("p-%d", i)]; r != nil {
				c += r.n
			}
		}
		return c
	}
	var peakDone time.Time
	deadline := due.Add(maxWait)
	for time.Now().Before(deadline) {
		if peakDone.IsZero() && peakCount() >= peak {
			peakDone = time.Now()
		}
		// The loops last 5 s; wait for them and for late repeats.
		if !peakDone.IsZero() && time.Since(peakDone) > settle && time.Since(due) > 6*time.Second+settle {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	var lateness []time.Duration
	missing, extra, loopWrong, cancelledExtra := 0, 0, 0, 0
	for i := range peak {
		r := got[fmt.Sprintf("p-%d", i)]
		if r == nil {
			missing++
			continue
		}
		extra += r.n - 1
		lateness = append(lateness, r.late...)
	}
	loopHist := map[int]int{}
	for i := range loops {
		c := 0
		if r := got[fmt.Sprintf("l-%d", i)]; r != nil {
			c = r.n
		}
		loopHist[c]++
		switch {
		case i >= cancels && c != 5:
			loopWrong++
		case i < cancels && c > 5:
			cancelledExtra++
		}
	}
	slices.Sort(lateness)
	pct := func(p float64) string {
		if len(lateness) == 0 {
			return "-"
		}
		return lateness[int(float64(len(lateness)-1)*p)].Round(time.Millisecond).String()
	}
	peakTook := "never"
	if !peakDone.IsZero() {
		peakTook = peakDone.Sub(due).Round(time.Millisecond).String()
	}

	report := map[string]any{
		"definitions":             definitions,
		"ingest_seconds":          ingest.Seconds(),
		"ingest_per_second":       int(float64(definitions) / ingest.Seconds()),
		"peak":                    peak,
		"peak_delivered_after":    peakTook,
		"peak_missing":            missing,
		"peak_duplicates":         extra,
		"lateness_p50":            pct(.5),
		"lateness_p90":            pct(.9),
		"lateness_p99":            pct(.99),
		"lateness_max":            pct(1),
		"loops_not_exactly_5":     loopWrong,
		"cancelled_fired_over_5":  cancelledExtra,
		"loop_occurrences_counts": loopHist,
		"received":                total,
		"duplicate_event_ids":     dupIDs,
	}
	out, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(out))

	if missing > 0 || extra > 0 || loopWrong > 0 || cancelledExtra > 0 || dupIDs > 0 {
		log.Printf("FAIL: missing %d, duplicated %d, loops wrong %d, cancelled over 5 %d, duplicate ids %d", missing, extra, loopWrong, cancelledExtra, dupIDs)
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
