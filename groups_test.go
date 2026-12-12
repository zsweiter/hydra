package hydra

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"
)

func startGroupQueue(t *testing.T) (*queue, context.Context) {
	t.Helper()
	q := New(Config{MinWorkers: 1, MaxWorkers: 2, BatchSize: 10, LeaseTTL: time.Minute, MaxRetries: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopQueue(t, context.Background(), q) })
	return q, ctx
}

func upsertIn(t *testing.T, q *queue, ctx context.Context, id, group string) {
	t.Helper()
	sch := NewJobSchedule(id, id, []byte(id), IntervalRule(time.Hour))
	sch.Group = group
	if err := q.UpsertSchedule(ctx, "g", sch); err != nil {
		t.Fatal(err)
	}
}

func statusOf(t *testing.T, q *queue, ctx context.Context, id string) ScheduleStatus {
	t.Helper()
	sch, err := q.GetSchedule(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return sch.Status
}

// Group operations change every member of the group, and no
// schedule outside it; ResumeGroup leaves alone the members
// paused one by one.
func TestGroupLifecycle(t *testing.T) {
	q, ctx := startGroupQueue(t)
	for _, id := range []string{"a1", "a2", "a3"} {
		upsertIn(t, q, ctx, id, "tenant-a")
	}
	upsertIn(t, q, ctx, "b1", "tenant-b")
	upsertIn(t, q, ctx, "none", "")

	// a3 is paused on its own before the group is.
	if err := q.PauseSchedule(ctx, "g", "a3"); err != nil {
		t.Fatal(err)
	}
	if n, err := q.PauseGroup(ctx, "tenant-a"); err != nil || n != 2 {
		t.Fatalf("PauseGroup = %d, %v; want 2 (a3 was already paused)", n, err)
	}
	for id, want := range map[string]ScheduleStatus{"a1": SchedulePaused, "a2": SchedulePaused, "a3": SchedulePaused, "b1": ScheduleActive, "none": ScheduleActive} {
		if got := statusOf(t, q, ctx, id); got != want {
			t.Fatalf("%s = %v, want %v", id, got, want)
		}
	}

	if n, err := q.ResumeGroup(ctx, "tenant-a"); err != nil || n != 2 {
		t.Fatalf("ResumeGroup = %d, %v; want 2", n, err)
	}
	if got := statusOf(t, q, ctx, "a3"); got != SchedulePaused {
		t.Fatalf("a3 = %v: ResumeGroup resumed a schedule paused on its own", got)
	}
	a1, _ := q.GetSchedule(ctx, "a1")
	if a1.Status != ScheduleActive || a1.NextRunAt == nil || a1.Metadata[MetadataPausedByGroup] != "" {
		t.Fatalf("a1 after ResumeGroup = %v, next %v, metadata %v", a1.Status, a1.NextRunAt, a1.Metadata)
	}

	stats, err := q.GroupStats(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if want := map[ScheduleStatus]int64{ScheduleActive: 2, SchedulePaused: 1}; !maps.Equal(stats.Schedules, want) {
		t.Fatalf("schedules = %v, want %v", stats.Schedules, want)
	}

	if n, err := q.CancelGroup(ctx, "tenant-a"); err != nil || n != 3 {
		t.Fatalf("CancelGroup = %d, %v; want 3", n, err)
	}
	if got := statusOf(t, q, ctx, "a3"); got != ScheduleCancelled {
		t.Fatalf("a3 = %v, want cancelled", got)
	}
	if got := statusOf(t, q, ctx, "b1"); got != ScheduleActive {
		t.Fatalf("b1 = %v: another group changed", got)
	}

	if n, err := q.RemoveGroup(ctx, "tenant-a"); err != nil || n != 3 {
		t.Fatalf("RemoveGroup = %d, %v; want 3", n, err)
	}
	if ids, _ := q.GroupMembers(ctx, MemberQuery{Group: "tenant-a"}); len(ids) != 0 {
		t.Fatalf("members after RemoveGroup = %v", ids)
	}
	if ids, _ := q.GroupMembers(ctx, MemberQuery{Group: "tenant-b"}); fmt.Sprint(ids) != "[b1]" {
		t.Fatalf("members of tenant-b = %v", ids)
	}
}

// A group operation spans many pages.
func TestGroupManyMembers(t *testing.T) {
	q, ctx := startGroupQueue(t)
	const n = groupPage*2 + 7
	for i := range n {
		upsertIn(t, q, ctx, fmt.Sprintf("s%04d", i), "big")
	}
	if got, err := q.PauseGroup(ctx, "big"); err != nil || got != n {
		t.Fatalf("PauseGroup = %d, %v; want %d", got, err, n)
	}
	stats, _ := q.GroupStats(ctx, "big")
	if stats.Schedules[SchedulePaused] != n {
		t.Fatalf("paused = %v, want %d", stats.Schedules, n)
	}
}

// Members saved with a Version belong to a producer ordering its
// own changes: left out, and reported.
func TestGroupVersionedMembers(t *testing.T) {
	q, ctx := startGroupQueue(t)
	upsertIn(t, q, ctx, "plain", "g1")
	sch := NewJobSchedule("versioned", "versioned", nil, IntervalRule(time.Hour))
	sch.Group, sch.Version = "g1", 7
	if err := q.UpsertSchedule(ctx, "g", sch); err != nil {
		t.Fatal(err)
	}

	n, err := q.PauseGroup(ctx, "g1")
	if n != 1 || !errors.Is(err, ErrStaleVersion) {
		t.Fatalf("PauseGroup = %d, %v; want 1 and ErrStaleVersion", n, err)
	}
	if got := statusOf(t, q, ctx, "versioned"); got != ScheduleActive {
		t.Fatalf("versioned = %v, want active", got)
	}
}

// Jobs keep their group, generated jobs take their schedule's,
// and the group's jobs are counted and listed by status.
func TestGroupJobs(t *testing.T) {
	q, ctx := startGroupQueue(t)
	done := make(chan string, 10)
	q.Handle("work", func(_ context.Context, job *Job) error {
		defer func() { done <- job.ID }()
		if string(job.Data) == "fail" {
			return errors.New("boom")
		}
		return nil
	})

	for i, data := range []string{"ok", "ok", "fail"} {
		if err := q.Submit(ctx, "work", Job{ID: fmt.Sprintf("j%d", i), Data: []byte(data), Group: "batch-1"}); err != nil {
			t.Fatal(err)
		}
	}
	sch := NewJobSchedule("gen", "gen", []byte("ok"), OnceRule(time.Now()))
	sch.Group = "batch-1"
	if err := q.UpsertSchedule(ctx, "work", sch); err != nil {
		t.Fatal(err)
	}

	for range 4 {
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("timeout waiting for jobs")
		}
	}

	// Acks and dead letters land shortly after the worker returns.
	want := map[JobStatus]int64{StatusCompleted: 3, StatusDeadLetter: 1}
	var stats GroupStats
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var err error
		if stats, err = q.GroupStats(ctx, "batch-1"); err != nil {
			t.Fatal(err)
		}
		if maps.Equal(stats.Jobs, want) {
			break
		}
	}
	if !maps.Equal(stats.Jobs, want) {
		t.Fatalf("jobs = %v, want %v", stats.Jobs, want)
	}

	failed, err := q.ListJobs(ctx, JobQuery{Group: "batch-1", Statuses: []JobStatus{StatusDeadLetter}})
	if err != nil || len(failed) != 1 || failed[0].ID != "j2" {
		t.Fatalf("failed jobs = %v, %v; want j2", failed, err)
	}
	generated, _ := q.ListJobs(ctx, JobQuery{ScheduleID: "gen"})
	if len(generated) != 1 || generated[0].Group != "batch-1" {
		t.Fatalf("generated jobs = %v, want one in batch-1", generated)
	}
}

func TestGroupValidation(t *testing.T) {
	q, ctx := startGroupQueue(t)
	if err := q.Submit(ctx, "work", Job{Group: "has space"}); !errors.Is(err, ErrInvalidGroup) {
		t.Fatalf("Submit = %v, want ErrInvalidGroup", err)
	}
	sch := NewJobSchedule("x", "x", nil, IntervalRule(time.Hour))
	sch.Group = "bad\x00"
	if err := q.UpsertSchedule(ctx, "g", sch); !errors.Is(err, ErrInvalidGroup) {
		t.Fatalf("UpsertSchedule = %v, want ErrInvalidGroup", err)
	}
	if _, err := q.PauseGroup(ctx, ""); !errors.Is(err, ErrInvalidGroup) {
		t.Fatalf("PauseGroup(\"\") = %v, want ErrInvalidGroup", err)
	}
}
