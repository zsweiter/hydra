// Command ackflow drives hydra-scheduler end to end through a
// real NATS JetStream server, as an application would: a
// producer publishes schedule definitions, a consumer handles
// the occurrences and acknowledges them, or not.
//
// Run through scripts/e2e-ackflow.sh (make e2e-ackflow).
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/contract"
)

const (
	ackWait       = 2 * time.Second
	streamApp     = "APP"
	streamSched   = "SCHEDULES"
	consumerName  = "app-worker"
	schedulerCons = "hydra-scheduler"
)

type delivery struct {
	at, occurrence time.Time
	n              uint64
	answer         string
}

type app struct {
	mu    sync.Mutex
	total int
	order []string               // unique occurrence IDs in first-seen order
	seen  map[string][]delivery  // deliveries by occurrence ID
	bySub map[string][]time.Time // unique occurrences by subject
	raw   map[string]string      // raw ce-hydraoccurrence header by occurrence ID
	subj  map[string]string      // subject by occurrence ID
}

func newApp() *app {
	return &app{
		seen:  make(map[string][]delivery),
		bySub: make(map[string][]time.Time),
		raw:   make(map[string]string),
		subj:  make(map[string]string),
	}
}

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = nats.DefaultURL
	}

	nc, err := nats.Connect(natsURL)
	if err != nil {
		log.Fatalf("connect nats (%s): %v", natsURL, err)
	}
	defer func() {
		if err := nc.Drain(); err != nil {
			log.Print(err)
		}
	}()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatalf("jetstream init: %v", err)
	}

	if err := ensureTopology(ctx, js); err != nil {
		log.Fatalf("topology setup: %v", err)
	}

	waitUntil(ctx, "scheduler consumer ("+schedulerCons+")", func() bool {
		_, err := js.Consumer(ctx, streamSched, schedulerCons)
		return err == nil
	})

	worker := newApp()
	cc, err := startConsumer(ctx, js, worker.handle)
	if err != nil {
		log.Fatalf("start consumer: %v", err)
	}
	defer cc.Stop()

	floatingAt, err := publishFixtures(ctx, js)
	if err != nil {
		log.Fatalf("publish fixtures: %v", err)
	}

	waitUntil(ctx, "expected occurrences", func() bool {
		worker.mu.Lock()
		defer worker.mu.Unlock()
		return worker.deliveriesLocked("app.orders") >= 9 &&
			len(worker.bySub["app.tz.floating"]) >= 3 &&
			worker.deliveriesLocked("app.orders.rrule") >= 6
	})

	// Allow quiet window to verify no unexpected redeliveries or extra occurrences arrive.
	time.Sleep(2 * ackWait)

	failed := worker.check(floatingAt) || checkLogs(os.Getenv("SCHEDULER_LOG"))
	if failed {
		fmt.Println("\n=== RESULT: FAIL ===")
		os.Exit(1)
	}
	fmt.Println("\n=== RESULT: OK ===")
}

func ensureTopology(ctx context.Context, js jetstream.JetStream) error {
	streams := []jetstream.StreamConfig{
		{
			Name:       streamApp,
			Subjects:   []string{"app.>"},
			Duplicates: 2 * time.Minute,
		},
		{
			Name:       streamSched,
			Subjects:   []string{contract.DefinitionSubject("app.>")},
			Retention:  jetstream.WorkQueuePolicy,
			Duplicates: 2 * time.Minute,
		},
	}
	for _, cfg := range streams {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			return fmt.Errorf("stream %s: %w", cfg.Name, err)
		}
	}
	return nil
}

func startConsumer(ctx context.Context, js jetstream.JetStream, fn func(jetstream.Msg)) (jetstream.ConsumeContext, error) {
	stream, err := js.Stream(ctx, streamApp)
	if err != nil {
		return nil, err
	}
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       consumerName,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    5,
		FilterSubject: "app.>",
	})
	if err != nil {
		return nil, err
	}
	return cons.Consume(fn)
}

func publishFixtures(ctx context.Context, js jetstream.JetStream) (time.Time, error) {
	santiago, err := time.LoadLocation("America/Santiago")
	if err != nil {
		return time.Time{}, fmt.Errorf("load America/Santiago: %w", err)
	}

	floatingAt := time.Now().In(santiago).Add(4 * time.Second).Truncate(time.Second)
	floatingStr := floatingAt.Format("20060102T150405")
	otherStart := floatingAt.Add(time.Hour)

	type fixture struct {
		subject string
		def     contract.Definition
	}

	fixtures := []fixture{
		{
			subject: "app.orders",
			def:     contract.Definition{ID: "orders", Type: "interval", Rule: "PT1S", Count: 6},
		},
		{
			subject: "app.orders.rrule",
			def:     contract.Definition{ID: "orders-rrule", Type: "rrule", Rule: "FREQ=MINUTELY;COUNT=6", Count: 6},
		},
		{
			subject: "app.tz.floating",
			def: contract.Definition{
				ID: "tz-floating", Type: "rrule",
				Rule: "DTSTART=" + floatingStr + ";FREQ=SECONDLY;COUNT=3", Timezone: "America/Santiago",
			},
		},
		{
			subject: "app.tz.cron",
			def: contract.Definition{
				ID: "tz-cron", Type: "cron", Rule: "CRON_TZ=America/Santiago 0 8 * * *",
			},
		},
		{
			subject: "app.bad.conflict",
			def: contract.Definition{
				ID: "tz-conflict", Type: "rrule",
				Rule: "DTSTART=20260105T090000Z;FREQ=SECONDLY", Timezone: "America/Santiago",
			},
		},
		{
			subject: "app.bad.start",
			def: contract.Definition{
				ID: "start-conflict", Type: "rrule",
				Rule: "DTSTART=" + floatingStr + ";FREQ=SECONDLY", Timezone: "America/Santiago", Start: &otherStart,
			},
		},
		{
			subject: "app.bad.local",
			def: contract.Definition{
				ID: "local", Type: "rrule", Rule: "FREQ=SECONDLY", Timezone: "Local",
			},
		},
	}

	fmt.Println("--- Publishing definitions ---")
	for _, f := range fixtures {
		if err := publishOne(ctx, js, f.subject, f.def); err != nil {
			return time.Time{}, err
		}
		fmt.Printf("  PUB %-18s id=%-15s type=%-8s rule=%s\n", f.subject, f.def.ID, f.def.Type, f.def.Rule)
	}
	fmt.Println("--- Consuming occurrences ---")
	return floatingAt, nil
}

func publishOne(ctx context.Context, js jetstream.JetStream, subject string, d contract.Definition) error {
	eid := "def-" + d.ID
	hs, err := contract.Headers(
		contract.NATS,
		contract.Event{ID: eid, Source: "/ackflow", Type: "ackflow", ContentType: "application/json"},
		d,
	)
	if err != nil {
		return fmt.Errorf("%s headers: %w", d.ID, err)
	}

	msg := nats.NewMsg(contract.DefinitionSubject(subject))
	msg.Data = []byte(`{"order":42}`)
	for k, v := range hs {
		msg.Header.Set(k, v)
	}

	if _, err := js.PublishMsg(ctx, msg, jetstream.WithMsgID(eid)); err != nil {
		return fmt.Errorf("%s publish: %w", d.ID, err)
	}
	return nil
}

func (a *app) handle(m jetstream.Msg) {
	h := m.Headers()
	id := h.Get("ce-id")
	rawOcc := h.Get("ce-hydraoccurrence")
	occ, _ := time.Parse(time.RFC3339Nano, rawOcc)
	md, _ := m.Metadata()

	a.mu.Lock()
	a.total++
	seq := a.total

	answer := "ack"
	if _, ok := a.seen[id]; !ok {
		a.order = append(a.order, id)
		a.bySub[m.Subject()] = append(a.bySub[m.Subject()], occ)
		a.raw[id] = rawOcc
		a.subj[id] = m.Subject()
	}

	if m.Subject() == "app.orders" && md.NumDelivered == 1 {
		switch a.indexLocked("app.orders", id) {
		case 2:
			answer = "nak"
		case 3:
			answer = "nak 1s"
		case 4:
			answer = "none"
		case 5:
			answer = "term"
		}
	}

	a.seen[id] = append(a.seen[id], delivery{
		at:         time.Now(),
		occurrence: occ,
		n:          md.NumDelivered,
		answer:     answer,
	})
	a.mu.Unlock()

	fmt.Printf("  [%02d] sub=%-18s deliv=#%-2d act=%-7s occ=%s payload=%s\n",
		seq, m.Subject(), md.NumDelivered, answer, rawOcc, strings.TrimSpace(string(m.Data())))

	switch answer {
	case "nak":
		_ = m.Nak()
	case "nak 1s":
		_ = m.NakWithDelay(time.Second)
	case "none":
		// intentionally no ack/nak/term to test AckWait redelivery
	case "term":
		_ = m.Term()
	default:
		_ = m.Ack()
	}
}

func (a *app) indexLocked(subject, id string) int {
	i := 0
	for _, o := range a.order {
		if a.subj[o] == subject {
			i++
		}
		if o == id {
			return i
		}
	}
	return 0
}

func (a *app) deliveriesLocked(subject string) int {
	n := 0
	for _, id := range a.order {
		if a.subj[id] == subject {
			n += len(a.seen[id])
		}
	}
	return n
}

func (a *app) check(floatingAt time.Time) (failed bool) {
	a.mu.Lock()
	defer a.mu.Unlock()

	fail := func(format string, args ...any) {
		failed = true
		fmt.Printf("  FAIL: "+format+"\n", args...)
	}

	fmt.Println("\n--- app.orders checks ---")
	want := map[int][]string{
		1: {"ack"},
		2: {"nak", "ack"},
		3: {"nak 1s", "ack"},
		4: {"none", "ack"},
		5: {"term"},
		6: {"ack"},
	}

	orderIdx := 0
	for _, id := range a.order {
		if a.subj[id] != "app.orders" {
			continue
		}
		orderIdx++
		ds := a.seen[id]

		var steps []string
		for _, d := range ds {
			steps = append(steps, fmt.Sprintf("#%d:%s", d.n, d.answer))
		}
		gapInfo := ""
		if len(ds) > 1 {
			gapInfo = fmt.Sprintf(" (redelivered after %s)", ds[1].at.Sub(ds[0].at).Round(100*time.Millisecond))
		}
		fmt.Printf("  #%d  occ=%s  [%s]%s\n", orderIdx, ds[0].occurrence.Format(time.TimeOnly), strings.Join(steps, " -> "), gapInfo)

		w := want[orderIdx]
		if len(ds) != len(w) {
			fail("occurrence %d delivered %d times, want %d", orderIdx, len(ds), len(w))
			continue
		}
		for j, d := range ds {
			if d.answer != w[j] || d.n != uint64(j+1) {
				fail("occurrence %d delivery %d: %s (#%d), want %s", orderIdx, j+1, d.answer, d.n, w[j])
			}
		}
		switch orderIdx {
		case 3:
			if gap := ds[1].at.Sub(ds[0].at); gap < 900*time.Millisecond {
				fail("nak with 1s delay redelivered after %s", gap)
			}
		case 4:
			if gap := ds[1].at.Sub(ds[0].at); gap < ackWait-200*time.Millisecond {
				fail("unanswered redelivered after %s, before AckWait %s", gap, ackWait)
			}
		}
	}
	if orderIdx != 6 {
		fail("app.orders: %d occurrences, want 6 (COUNT)", orderIdx)
	}

	fmt.Printf("\n--- app.tz.floating checks (DTSTART %s Santiago) ---\n", floatingAt.Format("15:04:05 MST"))
	fl := a.bySub["app.tz.floating"]
	for _, o := range fl {
		fmt.Printf("  %s  (%s)\n", o.UTC().Format(time.RFC3339), o.In(floatingAt.Location()).Format("15:04:05 MST"))
	}
	if len(fl) != 3 || !fl[0].Equal(floatingAt) {
		fail("floating DTSTART: %v, want 3 from %s", fl, floatingAt.UTC())
	}

	for id, raw := range a.raw {
		if !strings.HasSuffix(raw, "Z") {
			fail("%s: hydraoccurrence %q is not UTC", id, raw)
		}
	}

	for _, sub := range []string{"app.tz.cron", "app.bad.conflict", "app.bad.start", "app.bad.local"} {
		if n := len(a.bySub[sub]); n > 0 {
			fail("%s fired %d times (expected 0)", sub, n)
		}
	}

	return failed
}

func checkLogs(path string) (failed bool) {
	fmt.Println("\n--- Scheduler log checks ---")
	if path == "" {
		fmt.Println("  SCHEDULER_LOG unset: skipped")
		return false
	}

	f, err := os.Open(path)
	if err != nil {
		fmt.Printf("  FAIL: open log: %v\n", err)
		return true
	}
	defer func() { _ = f.Close() }()

	var lines []map[string]any
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var l map[string]any
		if json.Unmarshal(sc.Bytes(), &l) == nil {
			lines = append(lines, l)
		}
	}

	find := func(match func(map[string]any) bool) map[string]any {
		for _, l := range lines {
			if match(l) {
				return l
			}
		}
		return nil
	}

	for _, l := range lines {
		if l["msg"] == "hydra-scheduler started" {
			fmt.Printf("  started: tzdata=%v version=%v\n", l["tzdata"], l["tzdata_version"])
		}
	}

	cronReg := find(func(l map[string]any) bool {
		return l["msg"] == "definition registered" && l["subject"] == "app.tz.cron"
	})
	if cronReg == nil || cronReg["timezone"] != "America/Santiago" {
		fmt.Printf("  FAIL: tz-cron registered as %v, want timezone America/Santiago\n", cronReg)
		failed = true
	} else {
		fmt.Printf("  OK: tz-cron level=%v timezone=%v (from CRON_TZ)\n", cronReg["level"], cronReg["timezone"])
	}

	invalidCases := map[string]string{
		"tz-conflict":    contract.AttrTimezone,
		"start-conflict": contract.AttrStart,
		"local":          contract.AttrTimezone,
	}
	for id, attr := range invalidCases {
		entry := find(func(l map[string]any) bool {
			return l["event"] == "definition_invalid" && l["recurrence_id"] == id
		})
		if entry == nil || entry["level"] != "ERROR" || entry["attribute"] != attr {
			fmt.Printf("  FAIL: %s logged %v, want ERROR definition_invalid on %s\n", id, entry, attr)
			failed = true
			continue
		}
		fmt.Printf("  OK: %-15s level=%v attr=%s msg=%v\n", id, entry["level"], entry["attribute"], entry["msg"])
	}

	return failed
}

func waitUntil(ctx context.Context, what string, ok func() bool) {
	for !ok() {
		select {
		case <-ctx.Done():
			log.Fatalf("timed out waiting for %s", what)
		case <-time.After(50 * time.Millisecond):
		}
	}
}
