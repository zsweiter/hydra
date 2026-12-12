package hydra

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSubmitAndProcessJob(t *testing.T) {
	q := New(Config{
		MinWorkers: 1,
		MaxWorkers: 2,
		BatchSize:  10,
		LeaseTTL:   time.Minute,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var received atomic.Bool
	var mu sync.Mutex
	processed := make(chan struct{}, 1)

	q.Handle("emails", func(ctx context.Context, job *Job) error {
		received.Store(true)
		mu.Lock()
		defer mu.Unlock()
		select {
		case processed <- struct{}{}:
		default:
		}
		return nil
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	if err := q.Submit(ctx, "emails", Job{
		Name: "test-email",
		Data: []byte("hello"),
	}); err != nil {
		t.Fatal(err)
	}

	select {
	case <-processed:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for job processing")
	}

	if !received.Load() {
		t.Fatal("worker was not invoked")
	}
}

func TestSubmitAndRetryOnFailure(t *testing.T) {
	q := New(Config{
		MinWorkers: 1,
		MaxWorkers: 2,
		BatchSize:  10,
		LeaseTTL:   100 * time.Millisecond,
		MaxRetries: 2,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var attempts atomic.Int32

	q.Handle("retry-queue", func(ctx context.Context, job *Job) error {
		attempts.Add(1)
		return assertErr{} // always fails
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	if err := q.Submit(ctx, "retry-queue", Job{
		Name: "retry-job",
		Data: []byte("will fail"),
		Backoff: BackoffPolicy{
			Type:   BackoffFixed,
			BaseMs: 10,
			MaxMs:  50,
		},
	}); err != nil {
		t.Fatal(err)
	}

	time.Sleep(2 * time.Second)

	if n := attempts.Load(); n < 2 {
		t.Fatalf("expected at least 2 attempts (initial + 1 retry), got %d", n)
	}
}

func TestScheduleInterval(t *testing.T) {
	q := New(Config{
		MinWorkers: 1,
		MaxWorkers: 2,
		BatchSize:  10,
		LeaseTTL:   time.Minute,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var count atomic.Int32

	q.Handle("ticker", func(ctx context.Context, job *Job) error {
		count.Add(1)
		return nil
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	schedule := NewJobSchedule("", "every-100ms", []byte("tick"),
		IntervalRule(100*time.Millisecond),
	)

	if err := q.UpsertSchedule(ctx, "ticker", schedule); err != nil {
		t.Fatal(err)
	}

	time.Sleep(600 * time.Millisecond)

	if n := count.Load(); n < 3 {
		t.Fatalf("expected at least 3 scheduled jobs, got %d", n)
	}
}

func TestPauseResumeSchedule(t *testing.T) {
	q := New(Config{
		MinWorkers: 1,
		MaxWorkers: 2,
		BatchSize:  10,
		LeaseTTL:   time.Minute,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var count atomic.Int32

	q.Handle("pausable", func(ctx context.Context, job *Job) error {
		count.Add(1)
		return nil
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	schedule := NewJobSchedule("sched-1", "every-50ms", []byte("tick"),
		IntervalRule(50*time.Millisecond),
	)

	if err := q.UpsertSchedule(ctx, "pausable", schedule); err != nil {
		t.Fatal(err)
	}

	time.Sleep(100 * time.Millisecond)
	countBefore := count.Load()
	if countBefore == 0 {
		t.Fatal("expected some jobs before pause")
	}

	// Small extra wait to avoid racing with the next tick
	time.Sleep(60 * time.Millisecond)
	if err := q.PauseSchedule(ctx, "pausable", "sched-1"); err != nil {
		t.Fatal(err)
	}
	afterPause := count.Load()

	// Wait long enough that another tick would have fired if
	// pause didn't work
	time.Sleep(150 * time.Millisecond)
	countAfterWait := count.Load()

	if countAfterWait != afterPause {
		t.Fatalf("expected no new jobs after pause, before=%d after=%d", afterPause, countAfterWait)
	}

	if err := q.ResumeSchedule(ctx, "pausable", "sched-1"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)

	if n := count.Load(); n <= countAfterWait {
		t.Fatal("expected new jobs after resume")
	}
}

func TestQueuePauseResume(t *testing.T) {
	q := New(Config{
		MinWorkers: 1,
		MaxWorkers: 2,
		BatchSize:  10,
		LeaseTTL:   time.Minute,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var count atomic.Int32

	q.Handle("slow", func(ctx context.Context, job *Job) error {
		count.Add(1)
		return nil
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	// Submit some jobs
	for range 5 {
		if err := q.Submit(ctx, "slow", Job{
			Name: "job",
			Data: []byte("data"),
		}); err != nil {
			t.Fatal(err)
		}
	}

	time.Sleep(500 * time.Millisecond)
	if count.Load() == 0 {
		t.Fatal("expected some jobs to process")
	}

	// Pause queue
	if err := q.Pause(ctx, "slow"); err != nil {
		t.Fatal(err)
	}
	beforePause := count.Load()

	for range 5 {
		if err := q.Submit(ctx, "slow", Job{
			Name: "job",
			Data: []byte("data"),
		}); err != nil {
			t.Fatal(err)
		}
	}

	time.Sleep(500 * time.Millisecond)
	if n := count.Load(); n != beforePause {
		t.Fatalf("expected no new processing during pause, before=%d after=%d", beforePause, n)
	}

	// Resume
	if err := q.Resume(ctx, "slow"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)

	if n := count.Load(); n <= beforePause {
		t.Fatal("expected processing after resume")
	}
}

func TestCancelSchedule(t *testing.T) {
	q := New(Config{
		MinWorkers: 1,
		MaxWorkers: 2,
		BatchSize:  10,
		LeaseTTL:   time.Minute,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var count atomic.Int32

	q.Handle("rm-test", func(ctx context.Context, job *Job) error {
		count.Add(1)
		return nil
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	schedule := NewJobSchedule("rm-sched", "every-50ms", []byte("tick"),
		IntervalRule(50*time.Millisecond),
	)

	if err := q.UpsertSchedule(ctx, "rm-test", schedule); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)

	if count.Load() == 0 {
		t.Fatal("expected some jobs before removal")
	}

	// Wait for a known state before removing
	time.Sleep(60 * time.Millisecond)
	countBeforeRemove := count.Load()
	if err := q.CancelSchedule(ctx, "rm-test", "rm-sched"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)

	if n := count.Load(); n != countBeforeRemove {
		t.Fatalf("expected no new jobs after removal, before=%d after=%d", countBeforeRemove, n)
	}
}

func TestMultipleQueues(t *testing.T) {
	q := New(Config{
		MinWorkers: 2,
		MaxWorkers: 4,
		BatchSize:  10,
		LeaseTTL:   time.Minute,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var emails atomic.Int32
	var reports atomic.Int32

	q.Handle("emails", func(ctx context.Context, job *Job) error {
		emails.Add(1)
		return nil
	})

	q.Handle("reports", func(ctx context.Context, job *Job) error {
		reports.Add(1)
		return nil
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	if err := q.Submit(ctx, "emails", Job{Name: "email-1", Data: []byte("e1")}); err != nil {
		t.Fatal(err)
	}
	if err := q.Submit(ctx, "emails", Job{Name: "email-2", Data: []byte("e2")}); err != nil {
		t.Fatal(err)
	}
	if err := q.Submit(ctx, "reports", Job{Name: "report-1", Data: []byte("r1")}); err != nil {
		t.Fatal(err)
	}

	time.Sleep(500 * time.Millisecond)

	if emails.Load() != 2 {
		t.Fatalf("expected 2 email jobs, got %d", emails.Load())
	}
	if reports.Load() != 1 {
		t.Fatalf("expected 1 report job, got %d", reports.Load())
	}
}

func TestStats(t *testing.T) {
	q := New(Config{
		MinWorkers: 1,
		MaxWorkers: 2,
		BatchSize:  10,
		LeaseTTL:   time.Minute,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	q.Handle("stats-q", func(ctx context.Context, job *Job) error {
		time.Sleep(50 * time.Millisecond)
		return nil
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	for range 3 {
		if err := q.Submit(ctx, "stats-q", Job{Name: "job", Data: []byte("data")}); err != nil {
			t.Fatal(err)
		}
	}

	time.Sleep(200 * time.Millisecond)

	stats, err := q.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if stats.ActiveWorkers == 0 {
		t.Fatal("expected active workers")
	}
}

type assertErr struct{}

func (assertErr) Error() string { return "test error" }

// Minimum workers must survive ScaleDownIdle; otherwise a job
// submitted after an idle period is never processed.
func TestJobProcessedAfterIdlePeriod(t *testing.T) {
	q := New(Config{
		MinWorkers:    1,
		MaxWorkers:    2,
		ScaleDownIdle: 50 * time.Millisecond,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	processed := make(chan struct{}, 1)
	q.Handle("idle", func(ctx context.Context, job *Job) error {
		processed <- struct{}{}
		return nil
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	time.Sleep(200 * time.Millisecond)

	if err := q.Submit(ctx, "idle", NewJob("", "late", nil, nil)); err != nil {
		t.Fatal(err)
	}

	select {
	case <-processed:
	case <-time.After(2 * time.Second):
		t.Fatal("job submitted after the idle period was never processed")
	}
}

// A job running longer than LeaseTTL must keep its lease, or
// the sync loop recovers it as an orphan and runs it twice.
func TestLongJobKeepsLease(t *testing.T) {
	q := New(Config{
		LeaseTTL:     90 * time.Millisecond,
		SyncInterval: 20 * time.Millisecond,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var runs atomic.Int32
	done := make(chan struct{})
	q.Handle("slow", func(ctx context.Context, job *Job) error {
		if runs.Add(1) == 1 {
			time.Sleep(400 * time.Millisecond)
			close(done)
		}
		return nil
	})

	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)

	if err := q.Submit(ctx, "slow", NewJob("", "slow", nil, nil)); err != nil {
		t.Fatal(err)
	}
	<-done
	time.Sleep(100 * time.Millisecond)

	if n := runs.Load(); n != 1 {
		t.Fatalf("job ran %d times, want 1", n)
	}
}
