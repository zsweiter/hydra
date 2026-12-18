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

// The strong part of the cache is LRU by bytes: storing past
// its budget evicts the least recently used payloads. Their
// weak entries survive, so a payload nobody uses costs the GC
// nothing, and one used again is filled from its weak entry.
func TestPayloadCacheLRUByBytes(t *testing.T) {
	var c payloadCache
	c.budgetBytes, c.budgetEntries = 250, 100

	updated := time.Now().Add(-time.Minute)
	fill := func(sch *domain.JobSchedule, id string) *domain.JobSchedule {
		sch.ID, sch.UpdatedAt, sch.Version = id, updated, 1
		return sch
	}

	c.store("a", payload{updatedAt: updated, version: 1, data: make([]byte, 100)})
	c.store("b", payload{data: make([]byte, 100)})
	if c.bytes != 200 || len(c.strong) != 2 {
		t.Fatalf("after 2 stores: %d bytes in %d entries", c.bytes, len(c.strong))
	}
	c.store("c", payload{data: make([]byte, 100)})
	// 300 bytes do not fit: the oldest (a) leaves strong, and
	// its weak entry stays.
	if got := strongIDs(&c); len(got) != 2 || got[0] != "b" || c.weak["a"].Value() == nil {
		t.Fatalf("after c: strong %v, weak a: %v", got, c.weak["a"].Value())
	}
	c.store("d", payload{data: make([]byte, 100)})
	if got := strongIDs(&c); len(got) != 2 || got[0] != "c" {
		t.Fatalf("after d: strong %v", got)
	}

	// A payload already cached only moves its bytes.
	c.store("d", payload{data: make([]byte, 50)})
	if c.bytes != 150 {
		t.Fatalf("re-store: %d bytes, want 150", c.bytes)
	}
	// Dropping releases its bytes and both entries.
	c.drop("d")
	if c.bytes != 100 || len(c.strong) != 1 {
		t.Fatalf("after drop: %d bytes, %d entries", c.bytes, len(c.strong))
	}

	// Filling from the weak entry resurrects it into strong.
	sch := fill(&domain.JobSchedule{}, "a")
	if !c.fill(sch) || len(sch.Data) != 100 {
		t.Fatalf("fill from weak: %v, data %d", sch, len(sch.Data))
	}
	if got := strongIDs(&c); len(got) != 2 || got[0] != "c" || got[1] != "a" {
		t.Fatalf("after resurrection: strong %v", got)
	}

	// The stale revision leaves strong, and a matching weak
	// entry can still fill.
	newer := updated.Add(time.Minute)
	c.store("a", payload{updatedAt: newer, version: 2, data: make([]byte, 100)})
	stale := &domain.JobSchedule{ID: "a", UpdatedAt: newer, Version: 2}
	if !c.fill(stale) {
		t.Fatal("fill the new revision: not cached")
	}
	if c.fill(fill(&domain.JobSchedule{}, "b")) {
		t.Fatal("b was evicted from strong: must not fill")
	}
}

// A payload bigger than the whole budget is never held
// strongly: it costs only its weak entry.
func TestPayloadCacheOversize(t *testing.T) {
	var c payloadCache
	c.budgetBytes, c.budgetEntries = 64, 100

	updated := time.Now().Add(-time.Minute)
	c.store("big", payload{updatedAt: updated, version: 1, data: make([]byte, 1000)})
	if len(c.strong) != 0 || c.bytes != 0 {
		t.Fatalf("oversize payload cached: %d entries, %d bytes", len(c.strong), c.bytes)
	}
	sch := &domain.JobSchedule{ID: "big", UpdatedAt: updated, Version: 1}
	if !c.fill(sch) || len(sch.Data) != 1000 {
		t.Fatalf("fill from weak: %v, data %d", sch, len(sch.Data))
	}
	// Weakness is bounded by the budget, not by us, so it
	// stays empty here.
	if _, ok := c.strong["big"]; ok {
		t.Fatal("resurrection must not cache an oversize payload")
	}
}

// strongIDs lists the ids in the strong LRU, oldest first.
func strongIDs(c *payloadCache) []string {
	var ids []string
	for el := c.order.Front(); el != nil; el = el.Next() {
		ids = append(ids, el.Value.(*strongPayload).id)
	}
	return ids
}
