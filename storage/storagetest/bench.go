package storagetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/scheduler"
	"github.com/zsweiter/hydra/storage"
)

// BenchFactory returns an empty storage for one benchmark run,
// and registers its cleanup (b.Cleanup) itself.
type BenchFactory func(b *testing.B) storage.Storage

// Bench runs the storage benchmarks. Every operation works on
// fresh rows (no benchmark reuses one ID across iterations or
// runs its queue dry), and ns/op is per job or occurrence.
func Bench(b *testing.B, newStore BenchFactory) {
	run := func(name string, fn func(*testing.B, storage.Storage)) {
		b.Run(name, func(b *testing.B) { fn(b, newStore(b)) })
	}

	run("SaveJob", benchSaveJob)
	run("ClaimAck", benchClaimAck(1))
	run("ClaimAckBatch10", benchClaimAck(10))
	run("ClaimAckParallel8", benchClaimAckParallel)
	run("FailRetry", benchFailRetry)
	run("ClaimOccurrence", benchClaimOccurrence)
	run("ClaimOccurrencesBatch500", benchClaimBatch)
	run("LoadDueWindow", benchLoadDue)
	run("LoadDueDense", benchLoadDueDense)
	run("LoadSchedules500", benchLoadSchedules)
	run("LoadSchedules500Bridge", benchLoadBridge(false))
	run("LoadSchedulesLight500Bridge", benchLoadBridge(true))
	run("FirePeakDirect", benchFirePeak(true, 0))
	run("FirePeakDirectClaim1", benchFirePeak(true, 1))
	run("FirePeakDirectClaim4", benchFirePeak(true, 4))
	run("FirePeakOutbox", benchFirePeak(false, 0))
}

func benchJob(prefix string, i int) *domain.Job {
	return &domain.Job{ID: fmt.Sprintf("%s-%d", prefix, i), Queue: "bench", Data: []byte(`{"n":1}`),
		MaxAttempts: 3, Backoff: domain.DefaultBackoff(), Metadata: map[string]string{}}
}

func fill(b *testing.B, s storage.Storage, prefix string, n int) {
	b.Helper()
	ctx := context.Background()
	for i := range n {
		if err := s.SaveJob(ctx, benchJob(prefix, i)); err != nil {
			b.Fatal(err)
		}
	}
}

// One durable write of a new job.
func benchSaveJob(b *testing.B, s storage.Storage) {
	ctx := context.Background()
	i := 0
	for b.Loop() {
		i++
		if err := s.SaveJob(ctx, benchJob("j", i)); err != nil {
			b.Fatal(err)
		}
	}
}

// Claim batch jobs and ack them together, as the dispatcher and
// the worker pool do.
func benchClaimAck(batch int) func(*testing.B, storage.Storage) {
	return func(b *testing.B, s storage.Storage) {
		ctx := context.Background()
		fill(b, s, "c", b.N+batch)
		b.ResetTimer()
		for done := 0; done < b.N; {
			leased, err := s.ClaimJobs(ctx, "bench", "w", batch, time.Minute)
			if err != nil || len(leased) == 0 {
				b.Fatalf("claimed %d: %v", len(leased), err)
			}
			ids := make([]string, len(leased))
			for i, l := range leased {
				ids[i] = l.Job.ID
			}
			if err := s.AckJobs(ctx, ids); err != nil {
				b.Fatal(err)
			}
			done += len(leased)
		}
	}
}

// 8 workers claiming batches of 10 from one queue.
func benchClaimAckParallel(b *testing.B, s storage.Storage) {
	ctx := context.Background()
	fill(b, s, "p", b.N+100)
	var left atomic.Int64
	left.Store(int64(b.N))
	b.ResetTimer()

	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for left.Load() > 0 {
				leased, err := s.ClaimJobs(ctx, "bench", fmt.Sprint("w", w), 10, time.Minute)
				if err != nil {
					b.Error(err)
					return
				}
				ids := make([]string, len(leased))
				for i, l := range leased {
					ids[i] = l.Job.ID
				}
				if err := s.AckJobs(ctx, ids); err != nil {
					b.Error(err)
					return
				}
				left.Add(-int64(len(leased)))
			}
		})
	}
	wg.Wait()
}

// Claim one job and fail it: the backoff write.
func benchFailRetry(b *testing.B, s storage.Storage) {
	ctx := context.Background()
	fill(b, s, "f", b.N)
	b.ResetTimer()
	for range b.N {
		leased, err := s.ClaimJobs(ctx, "bench", "w", 1, time.Minute)
		if err != nil || len(leased) != 1 {
			b.Fatalf("claimed %d: %v", len(leased), err)
		}
		if _, err := s.FailJob(ctx, leased[0].Job, fmt.Errorf("boom")); err != nil {
			b.Fatal(err)
		}
	}
}

// One occurrence claimed with its job, one round trip each.
func benchClaimOccurrence(b *testing.B, s storage.Storage) {
	ctx := context.Background()
	start := time.Now().Truncate(time.Millisecond)
	sch := domain.NewJobSchedule("occ", "occ", nil, domain.NewIntervalScheduleRule(time.Millisecond))
	sch.Queue = "bench"
	sch.NextRunAt = &start
	if err := s.SaveSchedule(ctx, &sch); err != nil {
		b.Fatal(err)
	}

	at := start
	i := 0
	for b.Loop() {
		i++
		next := at.Add(time.Millisecond)
		ok, err := storage.ClaimOne(ctx, s, "occ", at, next, []*domain.Job{benchJob("o", i)})
		if err != nil || !ok {
			b.Fatalf("claim %d: %v %v", i, ok, err)
		}
		at = next
	}
}

func saveDue(b *testing.B, s storage.Storage, prefix string, n int, at time.Time) []string {
	b.Helper()
	ctx := context.Background()
	ids := make([]string, n)
	// Saved in batches: one by one, a peak of a few hundred
	// thousand would take minutes to set up on a store that
	// syncs every write.
	batch := make([]*domain.JobSchedule, 0, 1000)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		errs, err := s.SaveSchedules(ctx, batch)
		if err == nil {
			err = errors.Join(errs...)
		}
		if err != nil {
			b.Fatal(err)
		}
		batch = batch[:0]
	}
	for i := range n {
		ids[i] = fmt.Sprintf("%s-%06d", prefix, i)
		sch := domain.NewJobSchedule(ids[i], "reminders", []byte(`{"text":"take your medication"}`),
			domain.NewCronScheduleRule("0 9 * * *"))
		sch.Queue = "bench"
		sch.NextRunAt = &at
		batch = append(batch, &sch)
		if len(batch) == cap(batch) {
			flush()
		}
	}
	flush()
	return ids
}

// A peak: 500 schedules due together claimed in one call,
// delivered directly (no job stored). ns/op is per occurrence.
func benchClaimBatch(b *testing.B, s storage.Storage) {
	ctx := context.Background()
	const batch = 500
	due := time.Now().Truncate(time.Millisecond)
	ids := saveDue(b, s, "peak", batch, due)

	at := due
	b.ResetTimer()
	for done := 0; done < b.N; done += batch {
		// Every schedule moves together, so the last round
		// claims them all too; ns/op stays per occurrence for
		// b.N >= batch.
		next := at.Add(time.Millisecond)
		claims := make([]storage.Claim, batch)
		for i, id := range ids {
			claims[i] = storage.Claim{ScheduleID: id, Expected: at, Next: next, Generated: 1}
		}
		ok, err := s.ClaimOccurrences(ctx, claims)
		if err != nil {
			b.Fatal(err)
		}
		for i := range ok {
			if !ok[i] {
				b.Fatalf("claim %s lost", ids[i])
			}
		}
		at = next
	}
}

// Loading the scheduler window: 1000 due among 10000 schedules.
func benchLoadDue(b *testing.B, s storage.Storage) {
	ctx := context.Background()
	now := time.Now()
	for i := range 10_000 {
		next := now.Add(time.Duration(i) * 6 * time.Second)
		sch := domain.NewJobSchedule(fmt.Sprint("s", i), "s", []byte(`{"text":"payload"}`), domain.NewIntervalScheduleRule(time.Hour))
		sch.Queue = "bench"
		sch.NextRunAt = &next
		if err := s.SaveSchedule(ctx, &sch); err != nil {
			b.Fatal(err)
		}
	}
	before := now.Add(999 * 6 * time.Second)
	b.ResetTimer()
	for b.Loop() {
		got, err := s.LoadDueSchedules(ctx, storage.DueQuery{Before: before, Limit: 10_000})
		if err != nil || len(got) != 1000 {
			b.Fatalf("got %d: %v", len(got), err)
		}
	}
}

// A dense window, as at a peak: 20000 schedules due within a
// minute, spread over every shard, loaded 5000 at a time (the
// window limit). Stores that read each shard separately (Redis)
// must merge them and read only the first 5000.
func benchLoadDueDense(b *testing.B, s storage.Storage) {
	ctx := context.Background()
	now := time.Now().Truncate(time.Millisecond)
	const n, limit = 20_000, 5_000
	batch := make([]*domain.JobSchedule, 0, 500)
	for i := range n {
		next := now.Add(time.Duration(i%60_000) * time.Millisecond)
		sch := domain.NewJobSchedule(fmt.Sprintf("d%06d", i), "d", []byte(`{"text":"payload"}`), domain.NewIntervalScheduleRule(time.Hour))
		sch.Queue = "bench"
		sch.NextRunAt = &next
		batch = append(batch, &sch)
		if len(batch) == cap(batch) || i == n-1 {
			if _, err := s.SaveSchedules(ctx, batch); err != nil {
				b.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	before := now.Add(time.Minute)
	b.ResetTimer()
	for b.Loop() {
		got, err := s.LoadDueSchedules(ctx, storage.DueQuery{Before: before, Limit: limit})
		if err != nil || len(got) != limit {
			b.Fatalf("got %d: %v", len(got), err)
		}
	}
}

// bridgeMetadata is what the broker bridge stores with a
// schedule: its target, identity, revision bookkeeping and the
// encoded header template of the messages it publishes.
func bridgeMetadata(i int) map[string]string {
	headers := `4,6;12:content-type1;16:application/json` +
		`14:ce-specversion1;3:1.0` +
		`7:ce-type1;38:com.example.billing.invoice.reminder.v1` +
		`9:ce-source1;45:https://billing.example.com/schedules/reminder` +
		`11:traceparent1;55:00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01` +
		`13:x-tenant-id1;36:7d4f6c8e-1b2a-4c3d-9e8f-a1b2c3d4e5f6`
	return map[string]string{
		"bridge.headers":     headers,
		"bridge.target":      "billing.invoices.reminders",
		"bridge.id":          fmt.Sprintf("invoice-reminder-%08d", i),
		"bridge.offset":      "0",
		"bridge.jitter":      "5s",
		"bridge.revision":    "3",
		"bridge.fingerprint": "sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
		"bridge.trace_id":    "4bf92f3577b34da6a3ce929d0e0e4736",
	}
}

// Loading a fire batch of bridge schedules: 500 with realistic
// metadata (8 keys, a ~300-byte header template) and a 200-byte
// body, in full or, when the store supports it, without the
// payload (storage.LightScheduleLoader).
func benchLoadBridge(light bool) func(*testing.B, storage.Storage) {
	return func(b *testing.B, s storage.Storage) {
		ctx := context.Background()
		load := s.LoadSchedules
		if light {
			ll, ok := s.(storage.LightScheduleLoader)
			if !ok {
				b.Skip("no storage.LightScheduleLoader")
			}
			load = ll.LoadSchedulesLight
		}

		body := []byte(`{"invoice":"INV-2026-000123","customer":"cus_9f86d081884c7d65","amount":129900,` +
			`"currency":"EUR","due":"2026-12-31","template":"reminder-3","locale":"es-ES","channel":"email","ref":"r-0123456789","ok":1}`)
		at := time.Now()
		ids := make([]string, 500)
		batch := make([]*domain.JobSchedule, 500)
		for i := range ids {
			ids[i] = fmt.Sprintf("bridge-%06d", i)
			sch := domain.NewJobSchedule(ids[i], "invoice-reminder", body, domain.NewCronScheduleRule("0 9 * * *"))
			sch.Queue = "bench"
			sch.NextRunAt = &at
			sch.Metadata = bridgeMetadata(i)
			batch[i] = &sch
		}
		if _, err := s.SaveSchedules(ctx, batch); err != nil {
			b.Fatal(err)
		}

		b.ResetTimer()
		for b.Loop() {
			got, err := load(ctx, ids)
			if err != nil || len(got) != 500 {
				b.Fatalf("got %d: %v", len(got), err)
			}
		}
	}
}

// Loading the payloads of a fire batch.
func benchLoadSchedules(b *testing.B, s storage.Storage) {
	ctx := context.Background()
	ids := saveDue(b, s, "load", 500, time.Now())
	b.ResetTimer()
	for b.Loop() {
		got, err := s.LoadSchedules(ctx, ids)
		if err != nil || len(got) != 500 {
			b.Fatalf("got %d: %v", len(got), err)
		}
	}
}

// The whole scheduler on this store: n schedules due at the
// same instant, fired until every occurrence is claimed. With
// direct delivery nothing but the claims is written; with the
// outbox every occurrence also stores a job. ns/op is per
// occurrence. concurrency > 0 sets how many claim round trips
// run at once (scheduler.SetFireBatch); 0 keeps the default.
func benchFirePeak(direct bool, concurrency int) func(*testing.B, storage.Storage) {
	return func(b *testing.B, s storage.Storage) {
		ctx := context.Background()
		n := max(b.N, 1)
		saveDue(b, s, "fire", n, time.Now().Add(-time.Second).Truncate(time.Millisecond))

		// The store itself, not a wrapper: the scheduler uses
		// its optional interfaces (light loads, claim limit).
		sched := scheduler.New(s, nil)
		sched.SetWindow(time.Minute, n)
		sched.SetFireBatch(0, concurrency)
		if direct {
			sched.SetDirect(func(domain.QueueName) scheduler.DirectFunc {
				return func(context.Context, []*domain.Job) []error { return nil }
			})
		}

		b.ResetTimer()
		if err := sched.Load(ctx); err != nil {
			b.Fatal(err)
		}
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := sched.Run(runCtx); err != nil && !errors.Is(err, context.Canceled) {
				b.Error(err)
			}
		}()

		deadline := time.Now().Add(5 * time.Minute)
		for sched.Stats().Claimed < int64(n) {
			if time.Now().After(deadline) {
				b.Fatalf("claimed %d of %d", sched.Stats().Claimed, n)
			}
			time.Sleep(2 * time.Millisecond)
		}
		b.StopTimer()
		cancel()
		<-done
	}
}
