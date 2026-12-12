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
	go func() { _ = s.Run(runCtx) }() // only returns ctx.Err(); not awaited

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

// The cache is bounded in bytes, not only in entries: a
// generation holding more data than its budget rolls over, so
// the payloads in the cache never add up to much more than
// twice the budget, whatever their size.
func TestPayloadCacheByteBudget(t *testing.T) {
	old := payloadCacheBytes
	payloadCacheBytes = 300
	t.Cleanup(func() { payloadCacheBytes = old })

	updated := time.Now().Add(-time.Minute)
	var c payloadCache
	c.store("a", payload{updatedAt: updated, version: 1, data: make([]byte, 100)})
	c.store("b", payload{data: make([]byte, 100)})
	if c.curBytes != 200 || len(c.cur) != 2 {
		t.Fatalf("after 2 stores: %d bytes in %d entries", c.curBytes, len(c.cur))
	}
	// 300 bytes fill the budget exactly: still one generation.
	c.store("c", payload{data: make([]byte, 100)})
	if len(c.cur) != 3 || c.curBytes != 300 || len(c.prev) != 0 {
		t.Fatalf("third store rotated early: cur %d entries %d bytes, prev %d", len(c.cur), c.curBytes, len(c.prev))
	}
	// One more payload rolls the generation: cur holds the
	// newcomer alone, prev holds the three.
	c.store("d", payload{data: make([]byte, 100)})
	if len(c.cur) != 1 || c.curBytes != 100 || len(c.prev) != 3 {
		t.Fatalf("after rollover: cur %d entries %d bytes, prev %d entries", len(c.cur), c.curBytes, len(c.prev))
	}
	// A payload already in this generation only moves its bytes.
	c.store("d", payload{data: make([]byte, 50)})
	if len(c.cur) != 1 || c.curBytes != 50 {
		t.Fatalf("re-store: %d entries %d bytes, want 1 entry and 50 bytes", len(c.cur), c.curBytes)
	}
	// Dropping releases its bytes.
	c.drop("d")
	if len(c.cur) != 0 || c.curBytes != 0 {
		t.Fatalf("after drop: %d entries %d bytes", len(c.cur), c.curBytes)
	}
	// Promotion from prev re-enters the accounting.
	c.store("e", payload{updatedAt: updated, version: 1, data: make([]byte, 100)})
	if len(c.cur) != 1 || c.curBytes != 100 {
		t.Fatalf("after e: %d entries %d bytes", len(c.cur), c.curBytes)
	}
	sch := domain.JobSchedule{ID: "a", UpdatedAt: updated, Version: 1}
	if !c.fill(&sch) || len(sch.Data) != 100 {
		t.Fatalf("fill from prev: %v, data %d", sch, len(sch.Data))
	}
	if len(c.cur) != 2 || c.curBytes != 200 {
		t.Fatalf("after promotion: %d entries %d bytes, want 2 entries and 200 bytes", len(c.cur), c.curBytes)
	}
}
