package scheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage/memory"
)

// countingStore counts how schedules are read when they fire.
type countingStore struct {
	*memory.Storage
	full, light atomic.Int64
}

func (s *countingStore) LoadSchedules(ctx context.Context, ids []string) ([]*domain.JobSchedule, error) {
	s.full.Add(int64(len(ids)))
	return s.Storage.LoadSchedules(ctx, ids)
}

func (s *countingStore) LoadSchedulesLight(ctx context.Context, ids []string) ([]*domain.JobSchedule, error) {
	s.light.Add(int64(len(ids)))
	return s.Storage.LoadSchedulesLight(ctx, ids)
}

// A schedule firing often is read in full once per revision;
// a change saved elsewhere (another instance: no event here)
// is read in full again and its new payload delivered.
func TestPayloadCacheByRevision(t *testing.T) {
	store := &countingStore{Storage: memory.New()}
	ctx := context.Background()

	sch := domain.NewJobSchedule("s1", "s1", []byte("v1"), domain.NewIntervalScheduleRule(20*time.Millisecond))
	sch.Queue = "q"
	if err := store.SaveSchedule(ctx, &sch); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var seen []string
	s := New(store, nil)
	s.SetOutbox(false)
	s.SetDirect(func(domain.QueueName) DirectFunc {
		return func(_ context.Context, jobs []*domain.Job) []error {
			mu.Lock()
			for _, j := range jobs {
				seen = append(seen, string(j.Data))
			}
			mu.Unlock()
			return nil
		}
	})
	if err := s.Load(ctx); err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go s.Run(runCtx)

	time.Sleep(300 * time.Millisecond)
	if full, light := store.full.Load(), store.light.Load(); full != 1 || light < 5 {
		t.Fatalf("read %d in full and %d light, want 1 in full and the rest light", full, light)
	}

	// Another instance saves a new payload: same rule, so the
	// progress is kept, but a new revision.
	cur, err := store.LoadSchedule(ctx, "s1")
	if err != nil {
		t.Fatal(err)
	}
	next := *cur
	next.Data = []byte("v2")
	time.Sleep(2 * time.Millisecond) // a later UpdatedAt
	if err := store.SaveSchedule(ctx, &next); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	cancel()

	mu.Lock()
	defer mu.Unlock()
	if last := seen[len(seen)-1]; last != "v2" {
		t.Fatalf("last payload %q, want v2 (seen %v)", last, seen)
	}
	if full := store.full.Load(); full != 2 {
		t.Fatalf("read %d in full, want 2 (one per revision)", full)
	}
}
