package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/memory"
)

// A NextRunAt stored with other zone data is not an occurrence
// of the rule any more: the scheduler fires the occurrence that
// replaces it, and its claim still finds the stored value.
func TestStaleZoneOccurrenceFiresCorrected(t *testing.T) {
	store := memory.New()
	ctx := context.Background()

	// Every minute in Santiago; stored 20 s off the minute, as no
	// minute rule computes it.
	rule := domain.NewCronScheduleRule("* * * * *").WithTimezone("America/Santiago")
	now := time.Now()
	stale := now.Truncate(time.Minute).Add(-40 * time.Second)
	last := stale.Add(-time.Minute)
	sch := domain.NewJobSchedule("z", "z", nil, rule)
	sch.Queue = "q"
	sch.MisfirePolicy = domain.MisfireCatchUp
	sch.NextRunAt, sch.LastRunAt = &stale, &last
	if err := store.SaveSchedule(ctx, &sch); err != nil {
		t.Fatal(err)
	}

	s := New(store, nil)
	if err := s.Load(ctx); err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = s.Run(runCtx) }() // only returns ctx.Err(); not awaited
	deadline := time.Now().Add(3 * time.Second)
	for s.Stats().Claimed == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	stop()

	if got := s.Stats().Rezoned; got != 1 {
		t.Fatalf("rezoned %d, want 1", got)
	}
	jobs, err := store.ListJobs(ctx, storage.JobQuery{ScheduleID: "z"})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) == 0 {
		t.Fatal("no job for the corrected occurrence")
	}
	// The minute nearest to the stale time, caught up.
	want, found := stale.Truncate(time.Minute), false
	for _, j := range jobs {
		found = found || j.RunAt.Equal(want)
		if j.RunAt.Second() != 0 {
			t.Fatalf("job at %s, off the minute", j.RunAt)
		}
	}
	if !found {
		t.Fatalf("no job at %s, the minute nearest to %s", want, stale)
	}
	got, _ := store.LoadSchedule(ctx, "z")
	if got.NextRunAt == nil || got.NextRunAt.Second() != 0 {
		t.Fatalf("next run %v, want on a minute", got.NextRunAt)
	}
}
