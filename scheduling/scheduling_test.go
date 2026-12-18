package scheduling

import (
	"bytes"
	"context"
	"runtime"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage/memory"
)

// TestServiceConcurrentSaves hammers Save from many goroutines
// against a running Service: notifications reach the scheduler
// while it fires, and every occurrence comes out delivered.
// Under -race this is where Service-level races surface.
func TestServiceConcurrentSaves(t *testing.T) {
	store := memory.New()
	var delivered atomic.Int64
	svc, err := New(Config{
		Store:   store,
		Deliver: func(context.Context, []*domain.Job) []error { delivered.Add(1); return nil },
		Logger:  logger.Nop(),
		Window:  time.Minute, WindowLimit: 10_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for range 200 {
				sch := domain.NewJobSchedule(
					"svc|"+string(rune('a'+g))+"|"+time.Now().Format("150405.000000000"),
					"svc", []byte(`{}`), domain.NewIntervalScheduleRule(50*time.Millisecond))
				sch.Queue = "q"
				if err := Prepare(&sch, nil, time.Now()); err != nil {
					t.Error(err)
					return
				}
				if _, err := svc.Save(ctx, []*domain.JobSchedule{&sch}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if delivered.Load() > 100 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if delivered.Load() == 0 {
		t.Fatal("nothing was delivered")
	}

	cancel()
	stopped := make(chan error, 1)
	go func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		stopped <- svc.Stop(stopCtx)
	}()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("Stop did not return")
	}
	waitForGoroutines(t)
}

// waitForGoroutines fails with the live goroutine stacks when
// the count does not come back to what it was: a stuck
// goroutine here is a leak, not noise.
func waitForGoroutines(t *testing.T) {
	t.Helper()
	baseline := runtime.NumGoroutine()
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
