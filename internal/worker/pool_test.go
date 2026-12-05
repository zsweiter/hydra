package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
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
		p.heartbeat("j")()
	}
}
