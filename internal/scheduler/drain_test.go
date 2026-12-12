package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage/memory"
)

// stopWhileDelivering runs a scheduler whose delivery takes
// hold (or until its ctx ends), stops it while the first
// occurrence is being delivered, and returns the stored
// schedule once Run returned.
func stopWhileDelivering(t *testing.T, hold, drain time.Duration) *domain.JobSchedule {
	t.Helper()
	store := memory.New()
	sch := domain.NewJobSchedule("s1", "s1", nil, domain.NewIntervalScheduleRule(20*time.Millisecond))
	sch.Queue = "q"
	if err := store.SaveSchedule(context.Background(), &sch); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{}, 1)
	s := New(store, nil)
	s.SetOutbox(false)
	s.SetDrainTimeout(drain)
	s.SetDirect(func(domain.QueueName) DirectFunc {
		return func(ctx context.Context, jobs []*domain.Job) []error {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-time.After(hold):
			case <-ctx.Done():
			}
			errs := make([]error, len(jobs))
			for i := range errs {
				errs[i] = ctx.Err()
			}
			return errs
		}
	})
	if err := s.Load(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := s.Run(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("run: %v", err)
		}
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("nothing delivered")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}

	got, err := store.LoadSchedule(context.Background(), "s1")
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// A batch being delivered when Run's context ends is finished:
// delivered and claimed, not abandoned in between, where it
// would be delivered again.
func TestRun_DrainsBatchUnderWay(t *testing.T) {
	got := stopWhileDelivering(t, 200*time.Millisecond, 5*time.Second)
	if got.GeneratedJobs != 1 {
		t.Fatalf("claimed %d occurrences, want the one delivered during the drain", got.GeneratedJobs)
	}
}

// Past the drain timeout the batch is abandoned unclaimed: its
// occurrence is fired again later.
func TestRun_DrainTimeoutAbandonsBatch(t *testing.T) {
	start := time.Now()
	got := stopWhileDelivering(t, time.Minute, 50*time.Millisecond)
	if got.GeneratedJobs != 0 {
		t.Fatalf("claimed %d occurrences whose delivery was cut short", got.GeneratedJobs)
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("stopping took %v with a 50ms drain timeout", took)
	}
}
