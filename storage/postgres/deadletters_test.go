//go:build !hydra_scheduler

// Dead letters and queue pausing belong to the embedded
// library's worker pool: a scheduler-only build
// (hydra_scheduler tag) carries neither table, so these tests do
// not either.
package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

func TestFailJobDeadLetter(t *testing.T) {
	s := newDB(t)
	ctx := context.Background()
	job := &domain.Job{ID: "j1", Queue: "emails", MaxAttempts: 1, Attempts: 1, Backoff: domain.DefaultBackoff()}
	if err := s.SaveJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	leased, _ := s.ClaimJobs(ctx, "emails", "w1", 10, time.Minute)

	result, err := s.FailJob(ctx, leased[0].Job, fmt.Errorf("dead"))
	if err != nil {
		t.Fatal(err)
	}
	if result.Action != storage.FailActionDeadLetter {
		t.Fatalf("expected dead letter, got %d", result.Action)
	}
	dlq, _ := s.ListDLQ(ctx, "emails")
	if len(dlq) != 1 {
		t.Fatalf("expected 1 DLQ, got %d", len(dlq))
	}
}

func TestListDLQ(t *testing.T) {
	s := newDB(t)
	ctx := context.Background()

	// Fail job to create DLQ entry
	job := &domain.Job{ID: "d1", Queue: "q", MaxAttempts: 1, Attempts: 1, Backoff: domain.DefaultBackoff()}
	if err := s.SaveJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	leased, _ := s.ClaimJobs(ctx, "q", "w1", 10, time.Minute)
	if _, err := s.FailJob(ctx, leased[0].Job, fmt.Errorf("fail")); err != nil {
		t.Fatal(err)
	}

	dlq, err := s.ListDLQ(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(dlq) != 1 {
		t.Fatalf("expected 1 DLQ entry, got %d", len(dlq))
	}
}

func TestRequeueDLQ(t *testing.T) {
	s := newDB(t)
	ctx := context.Background()

	job := &domain.Job{ID: "d1", Queue: "q", MaxAttempts: 1, Attempts: 1, Backoff: domain.DefaultBackoff()}
	if err := s.SaveJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	leased, _ := s.ClaimJobs(ctx, "q", "w1", 10, time.Minute)
	if _, err := s.FailJob(ctx, leased[0].Job, fmt.Errorf("fail")); err != nil {
		t.Fatal(err)
	}

	if err := s.RequeueDLQ(ctx, "d1"); err != nil {
		t.Fatal(err)
	}

	dlq, _ := s.ListDLQ(ctx, "")
	if len(dlq) != 0 {
		t.Fatal("DLQ entry not removed after requeue")
	}

	// Job should be claimable again
	leased, _ = s.ClaimJobs(ctx, "q", "w1", 10, time.Minute)
	if len(leased) != 1 {
		t.Fatal("requeued job not claimable")
	}
}

func TestPausedQueues(t *testing.T) {
	s := newDB(t)
	ctx := context.Background()

	if err := s.SetQueuePaused(ctx, "a", true); err != nil {
		t.Fatal(err)
	}
	if err := s.SetQueuePaused(ctx, "b", true); err != nil {
		t.Fatal(err)
	}
	if err := s.SetQueuePaused(ctx, "a", false); err != nil {
		t.Fatal(err)
	}

	paused, err := s.PausedQueues(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(paused) != 1 || paused[0] != "b" {
		t.Fatalf("paused = %v, want [b]", paused)
	}
}
