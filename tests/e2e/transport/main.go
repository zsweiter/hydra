// Command transport drives hydra-scheduler through
// gateway/client with the same code whichever way it takes
// definitions, and compares the two. Run through
// scripts/e2e-transport.sh (make e2e-transport), once against the
// standard image (NATS) and once against the -http one (HTTP):
//
//   - e2e: schedules, state, data and group changes, definitions
//     as events; it fails (exit status 1) unless every occurrence
//     expected arrives exactly once, with its data, and no other;
//   - bench: N upserts by 1, 8 and 64 concurrent producers: how
//     long a call takes, and how fast definitions are applied
//     (stored by the scheduler, read from its metrics);
//   - chaos: producers keep writing while the NATS server is
//     frozen (docker pause) for a few seconds; it fails if a
//     change the client was told succeeded is not applied.
//
// Results go to OUT as JSON; "compare a.json b.json" prints them
// side by side.
//
// Environment: NATS_URL, GATEWAY_URL, ADMIN_URL (the scheduler's
// metrics), WANT (nats or http: the transport the client must
// choose), N (default 2000), CONC (default 1,8,64),
// CHAOS_CONTAINER (the NATS container; no chaos without it), OUT.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	hydra_client "github.com/zsweiter/hydra/gateway/client"
)

const occurrences = "TRANSPORT_OCC" // the stream of occurrences, transport.>

type report struct {
	Transport string  `json:"transport"`
	E2E       string  `json:"e2e"`
	Bench     []bench `json:"bench"`
	Chaos     *chaos  `json:"chaos,omitempty"`
}

type bench struct {
	Producers   int     `json:"producers"`
	Calls       int     `json:"calls"`
	CallsPerSec float64 `json:"calls_per_sec"`
	P50ms       float64 `json:"p50_ms"`
	P99ms       float64 `json:"p99_ms"`
	MaxMs       float64 `json:"max_ms"`
	// AppliedPerSec: definitions the scheduler stored per second,
	// from the first call to the last stored.
	AppliedPerSec float64 `json:"applied_per_sec"`
	ApplyLagMs    float64 `json:"apply_lag_ms"` // last stored after the last call returned
}

type chaos struct {
	FrozenSeconds float64        `json:"frozen_seconds"`
	Calls         int            `json:"calls"`
	OK            int            `json:"ok"`
	Failed        map[string]int `json:"failed"`
	MaxCallMs     float64        `json:"max_call_ms"`
	Applied       int64          `json:"applied"`         // stored, of the chaos ids
	Lost          int            `json:"lost"`            // succeeded, not stored: must be 0
	StoredUnknown int64          `json:"stored_unknown"`  // failed (timed out), yet stored
	RecoveredInMs float64        `json:"recovered_in_ms"` // first success after the thaw
}

func main() {
	log.SetFlags(0)
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "setup":
			setup()
			return
		case "compare":
			compare(os.Args[2:])
			return
		}
	}

	ctx := context.Background()
	want := os.Getenv("WANT")
	scheduler, err := hydra_client.Connect(ctx,
		hydra_client.WithNATS(os.Getenv("NATS_URL")),
		hydra_client.WithGateway(os.Getenv("GATEWAY_URL")),
		hydra_client.WithPingWait(time.Second),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := scheduler.Close(); err != nil {
			log.Print(err)
		}
	}()
	if scheduler.Transport().String() != want {
		log.Fatalf("the client chose %s, want %s", scheduler.Transport(), want)
	}
	log.Printf("transport: %s", scheduler.Transport())

	r := report{Transport: want}
	r.E2E = "ok"
	if err := e2e(ctx, scheduler, want); err != nil {
		r.E2E = err.Error()
	}
	log.Printf("e2e: %s", r.E2E)

	n := envInt("N", 2000)
	for _, c := range strings.Split(env("CONC", "1,8,64"), ",") {
		conc, _ := strconv.Atoi(c)
		b, err := runBench(ctx, scheduler, want, n, conc)
		if err != nil {
			log.Fatalf("bench %d: %v", conc, err)
		}
		log.Printf("bench %+v", b)
		r.Bench = append(r.Bench, b)
	}

	if name := os.Getenv("CHAOS_CONTAINER"); name != "" {
		c, err := runChaos(ctx, scheduler, want, name)
		if err != nil {
			log.Fatalf("chaos: %v", err)
		}
		log.Printf("chaos %+v", *c)
		r.Chaos = c
	}

	out, _ := json.MarshalIndent(r, "", "  ")
	if path := os.Getenv("OUT"); path != "" {
		if err := os.WriteFile(path, out, 0o644); err != nil {
			log.Fatal(err)
		}
	}
	if r.E2E != "ok" || r.Chaos != nil && r.Chaos.Lost > 0 {
		os.Exit(1)
	}
}

// setup creates the streams of a deployment: definitions
// (SCHEDULES, schedule.>) and occurrences.
func setup() {
	nc, err := nats.Connect(os.Getenv("NATS_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	for name, subj := range map[string]string{"SCHEDULES": "schedule.>", occurrences: "transport.>"} {
		if _, err := js.CreateOrUpdateStream(context.Background(), jetstream.StreamConfig{Name: name, Subjects: []string{subj}}); err != nil {
			log.Fatal(err)
		}
	}
}

// e2e checks what fires, against what the calls asked for.
func e2e(ctx context.Context, scheduler *hydra_client.Scheduler, want string) error {
	q := "transport." + want + ".e2e"
	nc, err := nats.Connect(os.Getenv("NATS_URL"))
	if err != nil {
		return err
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	cons, err := js.OrderedConsumer(ctx, occurrences, jetstream.OrderedConsumerConfig{FilterSubjects: []string{q}, DeliverPolicy: jetstream.DeliverNewPolicy})
	if err != nil {
		return err
	}

	due := time.Now().Add(6 * time.Second).Truncate(time.Second)
	once := func(id string, data string, group string) hydra_client.JobSchedule {
		return hydra_client.JobSchedule{ID: id, Rule: hydra_client.OnceRule(due), Data: []byte(data), Group: group}
	}
	expect := map[string]int{}  // occurrences per schedule
	data := map[string]string{} // the data each must carry
	step := func(what string, err error) error {
		if err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		return nil
	}
	calls := []error{}
	do := func(what string, _ hydra_client.Result, err error) { calls = append(calls, step(what, err)) }

	r, err := scheduler.UpsertSchedule(ctx, q, once("fires", `{"n":1}`, ""))
	do("fires", r, err)
	expect["fires"], data["fires"] = 1, `{"n":1}`

	for _, id := range []string{"paused", "removed", "cancelled"} {
		r, err = scheduler.UpsertSchedule(ctx, q, once(id, `{}`, ""))
		do(id, r, err)
		expect[id] = 0
	}
	r, err = scheduler.PauseSchedule(ctx, q, "paused")
	do("pause", r, err)
	r, err = scheduler.RemoveSchedule(ctx, q, "removed")
	do("remove", r, err)
	r, err = scheduler.CancelSchedule(ctx, q, "cancelled")
	do("cancel", r, err)

	r, err = scheduler.UpsertSchedule(ctx, q, once("patched", `{"a":1}`, ""))
	do("patched", r, err)
	r, err = scheduler.ChangeScheduleData(ctx, q, "patched", hydra_client.DataChange{Op: hydra_client.DataPatch, Data: []byte(`{"b":2}`)})
	do("patch", r, err)
	expect["patched"], data["patched"] = 1, `{"a":1,"b":2}`

	twice := once("twice", `{"t":2}`, "")
	for range 2 {
		r, err = scheduler.UpsertSchedule(ctx, q, twice)
		do("twice", r, err)
	}
	expect["twice"], data["twice"] = 1, `{"t":2}`

	for i := range 3 {
		id := fmt.Sprintf("gp-%d", i)
		r, err = scheduler.UpsertSchedule(ctx, q, once(id, `{}`, "gp"))
		do(id, r, err)
		expect[id] = 0
	}
	// Paused right after its members, with nothing awaited: a
	// change of a group applies after what was published before
	// it, on both transports.
	r, err = scheduler.PauseGroup(ctx, q, "gp")
	do("pause group", r, err)
	for g := range 20 {
		group := fmt.Sprintf("burst-%d", g)
		for i := range 10 {
			id := fmt.Sprintf("%s-%d", group, i)
			r, err = scheduler.UpsertSchedule(ctx, q, once(id, `{}`, group))
			do(id, r, err)
			expect[id] = 0
		}
		r, err = scheduler.PauseGroup(ctx, q, group)
		do("pause "+group, r, err)
	}
	for i := range 2 {
		id := fmt.Sprintf("gr-%d", i)
		r, err = scheduler.UpsertSchedule(ctx, q, once(id, `{"g":1}`, "gr"))
		do(id, r, err)
		expect[id], data[id] = 1, `{"g":1}`
	}

	r, err = scheduler.UpsertSchedule(ctx, q, hydra_client.JobSchedule{ID: "every", Rule: hydra_client.IntervalRule(time.Second), MaxJobs: 3, Data: []byte(`{"i":1}`)})
	do("every", r, err)
	expect["every"], data["every"] = 3, `{"i":1}`

	r, err = scheduler.SendDefinition(ctx, q, hydra_client.Definition{
		ID: "ev-" + strconv.FormatInt(time.Now().UnixNano(), 36), Source: "/e2e", Type: "transport.e2e",
		DataContentType: "application/json", Data: []byte(`{"raw":true}`),
		Extensions: map[string]string{"recurrenceid": "raw", "recurrencetype": "once", "recurrencerule": due.UTC().Format(time.RFC3339)},
	})
	do("raw", r, err)
	expect["raw"], data["raw"] = 1, `{"raw":true}`

	if err := errors.Join(calls...); err != nil {
		return err
	}

	// Collect until the last is due and the stream stays quiet.
	got := map[string]int{}
	var problems []string
	// Until well after the last is due: one too many must show.
	deadline := due.Add(8 * time.Second)
	for time.Now().Before(deadline) {
		m, err := cons.Next(jetstream.FetchMaxWait(time.Until(deadline)))
		if err != nil {
			continue
		}
		id := m.Headers().Get("ce-hydraschedule")
		got[id]++
		if want, ok := data[id]; ok && !sameJSON(want, string(m.Data())) {
			problems = append(problems, fmt.Sprintf("%s carried %s, want %s", id, m.Data(), want))
		}
	}
	for _, id := range slices.Sorted(maps.Keys(union(expect, got))) {
		if got[id] != expect[id] {
			problems = append(problems, fmt.Sprintf("%s fired %d times, want %d", id, got[id], expect[id]))
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

// runBench makes n upserts by conc producers.
func runBench(ctx context.Context, scheduler *hydra_client.Scheduler, want string, n, conc int) (bench, error) {
	q := fmt.Sprintf("transport.%s.bench%d", want, conc)
	before, err := registered()
	if err != nil {
		return bench{}, err
	}
	lat := make([]time.Duration, n)
	var next atomic.Int64
	var failed atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for range conc {
		wg.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				t := time.Now()
				_, err := scheduler.UpsertSchedule(ctx, q, hydra_client.JobSchedule{
					ID: fmt.Sprintf("b%d", i), Rule: hydra_client.CronRule("0 3 1 1 *"), Data: []byte(`{"bench":true}`),
				})
				lat[i] = time.Since(t)
				if err != nil {
					failed.Add(1)
				}
			}
		})
	}
	wg.Wait()
	callsDone := time.Since(start)
	if f := failed.Load(); f > 0 {
		return bench{}, fmt.Errorf("%d calls failed", f)
	}
	if err := waitApplied(before+int64(n), time.Minute); err != nil {
		return bench{}, err
	}
	applied := time.Since(start)

	slices.Sort(lat)
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	return bench{
		Producers: conc, Calls: n,
		CallsPerSec:   float64(n) / callsDone.Seconds(),
		P50ms:         ms(lat[n/2]),
		P99ms:         ms(lat[n*99/100]),
		MaxMs:         ms(lat[n-1]),
		AppliedPerSec: float64(n) / applied.Seconds(),
		ApplyLagMs:    ms(applied - callsDone),
	}, nil
}

// runChaos writes while the NATS server is frozen.
func runChaos(ctx context.Context, scheduler *hydra_client.Scheduler, want, container string) (*chaos, error) {
	const (
		producers = 8
		freezeAt  = 3 * time.Second
		frozen    = 4 * time.Second
		total     = 14 * time.Second
	)
	q := "transport." + want + ".chaos"
	before, err := registered()
	if err != nil {
		return nil, err
	}

	var (
		mu       sync.Mutex
		c        = &chaos{FrozenSeconds: frozen.Seconds(), Failed: map[string]int{}}
		maxCall  time.Duration
		thawedAt time.Time
		firstOK  time.Time
		ok       atomic.Int64
		seq      atomic.Int64
	)
	start := time.Now()
	go func() {
		time.Sleep(freezeAt)
		if err := exec.Command("docker", "pause", container).Run(); err != nil {
			log.Printf("docker pause: %v", err)
		}
		time.Sleep(frozen)
		if err := exec.Command("docker", "unpause", container).Run(); err != nil {
			log.Printf("docker unpause: %v", err)
		}
		mu.Lock()
		thawedAt = time.Now()
		mu.Unlock()
	}()

	var wg sync.WaitGroup
	for range producers {
		wg.Go(func() {
			for time.Since(start) < total {
				i := seq.Add(1)
				call, cancel := context.WithTimeout(ctx, 2*time.Second)
				t := time.Now()
				_, err := scheduler.UpsertSchedule(call, q, hydra_client.JobSchedule{ID: fmt.Sprintf("x%d", i), Rule: hydra_client.CronRule("0 3 1 1 *")})
				d := time.Since(t)
				cancel()
				mu.Lock()
				c.Calls++
				maxCall = max(maxCall, d)
				if err == nil {
					ok.Add(1)
					if !thawedAt.IsZero() && firstOK.IsZero() {
						firstOK = time.Now()
					}
				} else {
					c.Failed[kind(err)]++
				}
				mu.Unlock()
				if err != nil {
					time.Sleep(50 * time.Millisecond)
				}
			}
		})
	}
	wg.Wait()

	c.OK = int(ok.Load())
	c.MaxCallMs = float64(maxCall.Milliseconds())
	if !firstOK.IsZero() {
		c.RecoveredInMs = float64(firstOK.Sub(thawedAt).Milliseconds())
	}
	// Every success must be applied; a timed-out call may be too.
	err = waitApplied(before+int64(c.OK), 30*time.Second)
	time.Sleep(2 * time.Second) // late ones, published before a timeout
	after, _ := registered()
	c.Applied = after - before
	if err != nil {
		c.Lost = c.OK - int(c.Applied)
	}
	c.StoredUnknown = max(c.Applied-int64(c.OK), 0)
	return c, nil
}

func kind(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, hydra_client.ErrUnavailable):
		return "unavailable"
	case errors.Is(err, hydra_client.ErrInvalid):
		return "invalid"
	}
	return err.Error()
}

// registered reads hydra_definitions_total{result="registered"}.
func registered() (int64, error) {
	resp, err := http.Get(os.Getenv("ADMIN_URL") + "/metrics")
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), `hydra_definitions_total{result="registered"} `); ok {
			return strconv.ParseInt(v, 10, 64)
		}
	}
	return 0, errors.New("no hydra_definitions_total in the metrics")
}

func waitApplied(target int64, within time.Duration) error {
	deadline := time.Now().Add(within)
	for {
		n, err := registered()
		if err == nil && n >= target {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%d of %d applied after %s (%v)", n, target, within, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// compare prints reports side by side.
func compare(paths []string) {
	var rs []report
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			log.Fatal(err)
		}
		var r report
		if err := json.Unmarshal(b, &r); err != nil {
			log.Fatal(err)
		}
		rs = append(rs, r)
	}
	fmt.Printf("%-28s", "")
	for _, r := range rs {
		fmt.Printf("%16s", r.Transport)
	}
	fmt.Println()
	row := func(name string, f func(r report) string) {
		fmt.Printf("%-28s", name)
		for _, r := range rs {
			fmt.Printf("%16s", f(r))
		}
		fmt.Println()
	}
	row("e2e", func(r report) string { return r.E2E })
	for i := range rs[0].Bench {
		p := rs[0].Bench[i].Producers
		at := func(r report) bench {
			for _, b := range r.Bench {
				if b.Producers == p {
					return b
				}
			}
			return bench{}
		}
		row(fmt.Sprintf("%d producers: calls/s", p), func(r report) string { return fmt.Sprintf("%.0f", at(r).CallsPerSec) })
		row("  call p50 / p99 ms", func(r report) string { return fmt.Sprintf("%.2f / %.2f", at(r).P50ms, at(r).P99ms) })
		row("  applied/s", func(r report) string { return fmt.Sprintf("%.0f", at(r).AppliedPerSec) })
		row("  apply lag ms", func(r report) string { return fmt.Sprintf("%.0f", at(r).ApplyLagMs) })
	}
	if rs[0].Chaos != nil {
		row("chaos: ok / calls", func(r report) string { return fmt.Sprintf("%d / %d", r.Chaos.OK, r.Chaos.Calls) })
		row("  failed", func(r report) string { return fmt.Sprint(r.Chaos.Failed) })
		row("  lost (must be 0)", func(r report) string { return fmt.Sprint(r.Chaos.Lost) })
		row("  stored though failed", func(r report) string { return fmt.Sprint(r.Chaos.StoredUnknown) })
		row("  max call ms", func(r report) string { return fmt.Sprintf("%.0f", r.Chaos.MaxCallMs) })
		row("  recovered in ms", func(r report) string { return fmt.Sprintf("%.0f", r.Chaos.RecoveredInMs) })
	}
}

func union(a, b map[string]int) map[string]int {
	u := maps.Clone(a)
	for k := range b {
		u[k] += 0
	}
	return u
}

func sameJSON(a, b string) bool {
	var x, y any
	if json.Unmarshal([]byte(a), &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return a == b
	}
	xb, _ := json.Marshal(x)
	yb, _ := json.Marshal(y)
	return string(xb) == string(yb)
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil && v > 0 {
		return v
	}
	return def
}
