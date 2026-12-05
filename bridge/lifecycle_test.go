package bridge

import (
	"maps"
	"testing"

	"github.com/zsweiter/hydra/domain"
)

func TestLifecycle(t *testing.T) {
	sch := &domain.JobSchedule{Metadata: map[string]string{
		metaStateAction: "pause", metaStateTrace: "t1", metaStateAt: "2026-01-01T00:00:00Z",
		metaSupersededBy: "s2", metaRevision: "3", "other": "x",
	}}
	want := map[string]string{
		"state_action": "pause", "state_trace_id": "t1", "state_at": "2026-01-01T00:00:00Z", "superseded_by": "s2",
	}
	if got := Lifecycle(sch); !maps.Equal(got, want) {
		t.Fatalf("Lifecycle = %v, want %v", got, want)
	}
}
