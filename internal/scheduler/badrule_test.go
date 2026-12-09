package scheduler

import (
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage/memory"
)

// A stored rule that does not compile is logged once per
// revision, not on every load.
func TestBadRuleLoggedOncePerRevision(t *testing.T) {
	s := New(memory.New(), func() {})
	at := time.Now()
	sch := &domain.JobSchedule{ID: "a", UpdatedAt: at}

	if !s.firstBadRule(sch) {
		t.Fatal("first failure not reported")
	}
	if s.firstBadRule(sch) {
		t.Fatal("same revision reported again")
	}
	sch.UpdatedAt = at.Add(time.Second)
	if !s.firstBadRule(sch) {
		t.Fatal("new revision not reported")
	}
	if !s.firstBadRule(&domain.JobSchedule{ID: "b", UpdatedAt: at}) {
		t.Fatal("other schedule not reported")
	}
}
