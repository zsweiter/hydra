package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"runtime/pprof"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage/memory"
)

// TestEventQueueOrderUnderConcurrency hammers the queue from
// many producers while nobody drains: the take must return
// every event exactly once, each producer's events in its
// push order. (Across producers the order is whichever CAS
// won: consumers only need per-schedule order, and one
// schedule's events come from one goroutine.)
func TestEventQueueOrderUnderConcurrency(t *testing.T) {
	const producers, each = 8, 1000
	type stamped struct {
		Producer, Seq int
	}
	q := &eventQueue{}

	var wg sync.WaitGroup
	for p := range producers {
		wg.Go(func() {
			for i := range each {
				b, _ := json.Marshal(stamped{p, i})
				q.push(Event{ScheduleID: string(b)})
			}
		})
	}
	wg.Wait()

	events := q.takeAll()
	if len(events) != producers*each {
		t.Fatalf("took %d events, want %d", len(events), producers*each)
	}
	last := make([]int, producers)
	for i := range last {
		last[i] = -1
	}
	for i, ev := range events {
		var st stamped
		if err := json.Unmarshal([]byte(ev.ScheduleID), &st); err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
		if st.Seq <= last[st.Producer] {
			t.Fatalf("producer %d out of order at position %d: %d after %d", st.Producer, i, st.Seq, last[st.Producer])
		}
		last[st.Producer] = st.Seq
	}
	for p, n := range last {
		if n != each-1 {
			t.Fatalf("producer %d's last event is %d, want %d", p, n, each-1)
		}
	}
	if again := q.takeAll(); len(again) != 0 {
		t.Fatalf("second take returned %d events, want none", len(again))
	}
}

// TestEventQueueTakesWhileProducing drains while producers
// push: every event lands exactly once, and the queue ends
// empty.
func TestEventQueueTakesWhileProducing(t *testing.T) {
	const producers, each = 4, 2000
	var pushed atomic.Int64
	q := &eventQueue{}
	done := make(chan struct{})

	var producersWG sync.WaitGroup
	for range producers {
		producersWG.Go(func() {
			for range each {
				q.push(Event{ScheduleID: "x"})
				pushed.Add(1)
			}
			done <- struct{}{}
		})
	}

	var taken atomic.Int64
	for producersDone := 0; producersDone < producers; {
		events := q.takeAll()
		taken.Add(int64(len(events)))
		select {
		case <-done:
			producersDone++
		default:
		}
	}
	producersWG.Wait()
	if left := q.takeAll(); len(left) > 0 {
		t.Fatalf("%d events left after the final take", len(left))
	}
	if got, want := taken.Load(), pushed.Load(); got != want {
		t.Fatalf("took %d events, %d were pushed", got, want)
	}
}

// TestSchedulerRaceStorm runs a live scheduler while every
// other entry point is hammered at once: notifies with
// snapshots, shard changes, stats and health reads, storage
// events. Under -race this is where data races surface; the
// scheduler must come out of the storm consistent and stop
// without leaving goroutines behind.
func TestSchedulerRaceStorm(t *testing.T) {
	baseline := runtime.NumGoroutine()

	store := memory.New()
	ctx := context.Background()
	due := time.Now().Add(-time.Second).Truncate(time.Millisecond)
	for i := range 200 {
		sch := domain.NewJobSchedule(fmt.Sprintf("storm|%07d", i), "storm", []byte(`{}`), domain.NewIntervalScheduleRule(50*time.Millisecond))
		sch.Queue = "q"
		sch.NextRunAt = &due
		if err := store.SaveSchedule(ctx, &sch); err != nil {
			t.Fatal(err)
		}
	}

	var delivered atomic.Int64
	s := New(store, func() {})
	s.SetOutbox(false)
	s.SetDirect(func(domain.QueueName) DirectFunc {
		return func(_ context.Context, jobs []*domain.Job) []error {
			delivered.Add(int64(len(jobs)))
			return nil
		}
	})
	if err := s.Load(ctx); err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(runCtx) }()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { // notifies: saves elsewhere, half with snapshots
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			sch := &domain.JobSchedule{
				ID: fmt.Sprintf("storm|%07d", i%200), Status: domain.ScheduleActive,
				UpdatedAt: time.Now(), Name: "storm", Queue: "q",
				Rule: domain.NewIntervalScheduleRule(50 * time.Millisecond),
			}
			if i%2 == 0 {
				s.Notify(Event{Type: EventScheduleAdded, ScheduleID: sch.ID, Schedule: sch})
			} else {
				s.Notify(Event{Type: EventScheduleAdded, ScheduleID: sch.ID})
			}
			time.Sleep(time.Millisecond)
		}
	})
	wg.Go(func() { // shard changes
		members := [][]string{
			{"a", "b", "c", "d"}, {"a", "b"}, {"a"},
		}
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			s.SetShards(domain.OwnedShards(members[i%len(members)][0], members[i%len(members)]))
			time.Sleep(time.Millisecond)
		}
	})
	wg.Go(func() { // reads
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = s.Stats()
			_ = s.owns("storm|000001")
			time.Sleep(time.Millisecond)
		}
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if delivered.Load() > 500 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	cancel()
	if err := <-runDone; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Run: %v", err)
	}

	waitForGoroutines(t, baseline)
}

// SetShards and the ownership reads race each other: the swap
// is atomic, so every read sees one full view and the last one
// written wins.
func TestSetShardsConcurrent(t *testing.T) {
	s := New(memory.New(), nil)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		sets := [][]int{nil, {1, 2, 3}, {2, 3, 4}, {1, 3, 5}}
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			s.SetShards(sets[i%len(sets)])
		}
	})
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		_ = s.owns("a|b")
		_ = s.shardFilter()
		_ = s.Stats()
	}
	close(stop)
	wg.Wait()

	// The last writer's view is what stands.
	for _, shards := range [][]int{nil, {1, 2, 3}, {2, 3, 4}, {1, 3, 5}} {
		s.SetShards(shards)
		view := s.shard.Load()
		if view == nil || view.shards == nil {
			if shards != nil {
				t.Fatalf("after SetShards(%v): view is every shard", shards)
			}
		} else if !slices.Equal(view.shards, shards) {
			t.Fatalf("after SetShards(%v): view holds %v", shards, view.shards)
		}
	}
}

// waitForGoroutines fails with the live goroutine stacks when
// count does not come back to baseline: a stuck goroutine here
// is a leak, not noise.
func waitForGoroutines(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		runtime.GC()
		if n := runtime.NumGoroutine(); n <= baseline {
			return
		} else if time.Now().After(deadline) {
			var out bytes.Buffer
			_ = pprof.Lookup("goroutine").WriteTo(&out, 2)
			t.Fatalf("goroutines did not return to %d (now %d):\n%s", baseline, runtime.NumGoroutine(), out.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}
