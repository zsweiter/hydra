package domain

import (
	"testing"
	"time"
)

func TestJobStatusRoundTrip(t *testing.T) {
	for _, st := range []JobStatus{StatusPending, StatusProcessing, StatusCompleted, StatusFailed, StatusDeadLetter} {
		if got := ParseJobStatus(st.String()); got != st {
			t.Errorf("ParseJobStatus(%q) = %v", st.String(), got)
		}
	}
	if ParseJobStatus("bogus") != StatusPending {
		t.Error("unknown status is not pending")
	}
}

func TestBackoffNeverNegative(t *testing.T) {
	b := DefaultBackoff()
	for _, attempt := range []int{1, 2, 8, 63, 64, 65, 1000} {
		d := b.NextDelay(attempt)
		if d <= 0 || d > time.Duration(b.MaxMs)*time.Millisecond {
			t.Errorf("attempt %d: delay %v", attempt, d)
		}
	}
	if got := b.NextDelay(1); got != 100*time.Millisecond {
		t.Errorf("first delay %v", got)
	}
	if got := b.NextDelay(3); got != 400*time.Millisecond {
		t.Errorf("third delay %v", got)
	}
}

func TestJobFail(t *testing.T) {
	now := time.Now()
	j := &Job{MaxAttempts: 2, Backoff: DefaultBackoff()}
	at, retry := j.Fail(now)
	if !retry || j.Status != StatusPending || !at.Equal(now.Add(100*time.Millisecond)) || !j.RunAt.Equal(at) || j.Attempts != 1 {
		t.Fatalf("first failure: %v %v %+v", at, retry, j)
	}
	if _, retry := j.Fail(now); retry || j.Status != StatusDeadLetter || j.Attempts != 2 {
		t.Fatalf("last failure: %v %+v", retry, j)
	}
}
