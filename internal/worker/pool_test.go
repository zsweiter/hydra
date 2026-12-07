package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/memory"
)

type leaseCounter struct {
	*memory.Storage
	extends atomic.Int64
}

func (s *leaseCounter) ExtendLease(ctx context.Context, jobID string, ttl time.Duration) error {
	s.extends.Add(1)
	return s.Storage.ExtendLease(ctx, jobID, ttl)
}

// The lease of a running job is extended, and no longer once
// its handler returned or panicked.
func TestHeartbeatStopsWithTheHandler(t *testing.T) {
	for name, handler := range map[string]Worker{
		"returns": func(context.Context, *domain.Job) error { time.Sleep(100 * time.Millisecond); return nil },
		"fails": func(context.Context, *domain.Job) error {
			time.Sleep(100 * time.Millisecond)
			return errors.New("boom")
		},
		"panics": func(context.Context, *domain.Job) error { time.Sleep(100 * time.Millisecond); panic("boom") },
	} {
		t.Run(name, func(t *testing.T) {
			store := &leaseCounter{Storage: memory.New()}
			reg := NewRegistry()
			reg.Register("q", handler)
			p := NewPool(reg, store, Config{MinWorkers: 1, MaxWorkers: 1, LeaseTTL: 60 * time.Millisecond})

			job := domain.NewJob("j1", "j", nil, nil)
			job.Queue = "q"
			p.processJob(&job)

			during := store.extends.Load()
			if during == 0 {
				t.Fatal("lease never extended while the handler ran")
			}
			time.Sleep(200 * time.Millisecond)
			if after := store.extends.Load(); after != during {
				t.Fatalf("lease extended %d more times after the handler ended", after-during)
			}
		})
	}
}

func BenchmarkHeartbeat(b *testing.B) {
	p := NewPool(NewRegistry(), memory.New(), Config{LeaseTTL: time.Minute})
	b.ReportAllocs()
	for b.Loop() {
		p.heartbeat("j", func(error) {})()
	}
}

// BenchmarkProcessJob measures what the pool adds to a job:
// running its handler and queueing its ack. A job of a schedule
// can be interrupted, so it also gets a cancellable context.
func BenchmarkProcessJob(b *testing.B) {
	for _, scheduled := range []bool{false, true} {
		b.Run(map[bool]string{false: "submitted", true: "scheduled"}[scheduled], func(b *testing.B) {
			reg := NewRegistry()
			reg.Register("q", func(context.Context, *domain.Job) error { return nil })
			p := NewPool(reg, memory.New(), Config{LeaseTTL: time.Minute})
			go p.runAcker()
			defer close(p.acks)
			job := domain.NewJob("j1", "j", nil, nil)
			job.Queue = "q"
			if scheduled {
				sid := "s"
				job.ScheduleID = &sid
			}
			b.ReportAllocs()
			for b.Loop() {
				p.processJob(&job)
			}
		})
	}
}

// A job interrupted on another instance (through the store
// alone) learns at its next lease extension: its context is
// cancelled with storage.ErrInterrupted, and it is released to
// run again with the new data, without an attempt counted.
func TestInterruptedOnAnotherInstance(t *testing.T) {
	store := memory.New()
	ctx := context.Background()
	sid := "s"
	job := domain.NewJob("j1", "j", []byte("v1"), nil)
	job.Queue, job.ScheduleID = "q", &sid
	if err := store.SaveJob(ctx, &job); err != nil {
		t.Fatal(err)
	}
	leased, err := store.ClaimJobs(ctx, "q", "w", 1, time.Minute)
	if err != nil || len(leased) != 1 {
		t.Fatalf("claimed %d, %v", len(leased), err)
	}

	causes := make(chan error, 1)
	reg := NewRegistry()
	reg.Register("q", func(jctx context.Context, _ *domain.Job) error {
		select {
		case <-jctx.Done():
		case <-time.After(5 * time.Second):
		}
		causes <- context.Cause(jctx)
		return jctx.Err()
	})
	p := NewPool(reg, store, Config{LeaseTTL: 300 * time.Millisecond})
	done := make(chan struct{})
	go func() { p.processJob(leased[0].Job); close(done) }()

	time.Sleep(50 * time.Millisecond)
	if ids, err := store.InterruptRunningJobs(ctx, "s", []byte("v2")); err != nil || len(ids) != 1 {
		t.Fatalf("interrupted %v, %v", ids, err)
	}

	select {
	case cause := <-causes:
		if !errors.Is(cause, storage.ErrInterrupted) {
			t.Fatalf("cancelled with %v, want ErrInterrupted", cause)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("not stopped at its lease extension")
	}
	<-done

	again, err := store.ClaimJobs(ctx, "q", "w", 1, time.Minute)
	if err != nil || len(again) != 1 || string(again[0].Job.Data) != "v2" || again[0].Job.Attempts != 0 {
		t.Fatalf("released as %+v, %v; want v2 pending with no attempt", again, err)
	}
}
