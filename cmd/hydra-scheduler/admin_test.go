package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage/memory"
)

// The group command counts a group's schedules by status, then
// lists its members, with the group as the producer named it;
// schedules --group lists them too.
func TestAdminGroup(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	for i, st := range []domain.ScheduleStatus{domain.ScheduleActive, domain.SchedulePaused, domain.ScheduleActive} {
		id := bridge.ScheduleKey("reminders", string(rune('a'+i)))
		sch := domain.NewJobSchedule(id, "reminders", nil, domain.NewIntervalScheduleRule(time.Hour))
		sch.Group = bridge.GroupKey("reminders", "tenant-7")
		sch.Metadata = map[string]string{"bridge.group": "tenant-7"}
		sch.Status = st
		if err := store.SaveSchedule(ctx, &sch); err != nil {
			t.Fatal(err)
		}
	}
	other := domain.NewJobSchedule("reminders|z", "reminders", nil, domain.NewIntervalScheduleRule(time.Hour))
	if err := store.SaveSchedule(ctx, &other); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	if err := adminGroup(ctx, store, []string{"reminders", "tenant-7", "--status", "active"}, json.NewEncoder(&out)); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var summary struct {
		Group     string
		Schedules int
		ByStatus  map[string]int `json:"by_status"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Group != "tenant-7" || summary.Schedules != 3 || summary.ByStatus["active"] != 2 || summary.ByStatus["paused"] != 1 {
		t.Fatalf("summary %s", lines[0])
	}
	if len(lines) != 3 || !strings.Contains(lines[1], `"id":"reminders|a"`) || !strings.Contains(lines[2], `"id":"reminders|c"`) ||
		!strings.Contains(lines[1], `"group":"tenant-7"`) {
		t.Fatalf("members:\n%s", out.String())
	}

	out.Reset()
	if err := adminSchedules(ctx, store, []string{"--group", "reminders", "tenant-7", "--limit", "10"}, json.NewEncoder(&out)); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(out.String(), "\n"); n != 3 || strings.Contains(out.String(), "reminders|z") {
		t.Fatalf("schedules --group:\n%s", out.String())
	}
}
