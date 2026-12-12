package storagetest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

// saveIn saves a schedule in group with the given status.
func saveIn(t *testing.T, s storage.Storage, id, group string, status domain.ScheduleStatus) *domain.JobSchedule {
	t.Helper()
	sch := domain.NewJobSchedule(id, id, []byte("payload-"+id), domain.NewIntervalScheduleRule(time.Minute))
	sch.Queue = "q"
	sch.Group = group
	sch.Status = status
	if err := s.SaveSchedule(context.Background(), &sch); err != nil {
		t.Fatal(err)
	}
	return &sch
}

func members(t *testing.T, s storage.Storage, q storage.MemberQuery) []string {
	t.Helper()
	got, err := s.GroupMembers(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// Schedules keep their group through every load, are listed and
// paged by it, leave it when moved to another or deleted, and
// are counted by status.
func testGroupSchedules(t *testing.T, s storage.Storage) {
	ctx := context.Background()
	saveIn(t, s, "a1", "g|a", domain.ScheduleActive)
	saveIn(t, s, "a2", "g|a", domain.SchedulePaused)
	saveIn(t, s, "a3", "g|a", domain.ScheduleActive)
	saveIn(t, s, "a3#1", "g|a", domain.ScheduleArchived)
	saveIn(t, s, "a4", "g|a", domain.ScheduleCancelled)
	saveIn(t, s, "b1", "g|b", domain.ScheduleActive)
	saveIn(t, s, "none", "", domain.ScheduleActive)

	// Every load carries the group, the light ones too: the
	// scheduler builds jobs from them.
	full, _ := s.LoadSchedules(ctx, []string{"a1"})
	one, err := s.LoadSchedule(ctx, "a1")
	if err != nil {
		t.Fatal(err)
	}
	due, _ := s.LoadDueSchedules(ctx, storage.DueQuery{Before: time.Now().Add(time.Hour)})
	var dueA1 *domain.JobSchedule
	for _, sch := range due {
		if sch.ID == "a1" {
			dueA1 = sch
		}
	}
	if len(full) != 1 || full[0].Group != "g|a" || one.Group != "g|a" || dueA1 == nil || dueA1.Group != "g|a" {
		t.Fatalf("group not loaded: LoadSchedules %v, LoadSchedule %q, LoadDueSchedules %v", full, one.Group, dueA1)
	}
	if l, ok := s.(storage.LightScheduleLoader); ok {
		light, _ := l.LoadSchedulesLight(ctx, []string{"a1"})
		if len(light) != 1 || light[0].Group != "g|a" {
			t.Fatalf("LoadSchedulesLight lost the group: %v", light)
		}
	}

	if got := members(t, s, storage.MemberQuery{Group: "g|a"}); fmt.Sprint(got) != "[a1 a2 a3 a3#1 a4]" {
		t.Fatalf("members = %v, want [a1 a2 a3 a3#1 a4]", got)
	}
	live := []domain.ScheduleStatus{domain.ScheduleActive, domain.SchedulePaused}
	if got := members(t, s, storage.MemberQuery{Group: "g|a", Statuses: live}); fmt.Sprint(got) != "[a1 a2 a3]" {
		t.Fatalf("live members = %v, want [a1 a2 a3]", got)
	}

	// Paging by ID, two at a time, skips and repeats nothing,
	// even when the members change status between pages.
	var paged []string
	for after := ""; ; {
		page := members(t, s, storage.MemberQuery{Group: "g|a", After: after, Limit: 2})
		paged = append(paged, page...)
		if len(page) < 2 {
			break
		}
		after = page[len(page)-1]
		if err := s.UpdateScheduleStatus(ctx, page[0], domain.SchedulePaused); err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(paged) != "[a1 a2 a3 a3#1 a4]" {
		t.Fatalf("paged members = %v", paged)
	}
	// Ungrouped schedules are not a group.
	if got := members(t, s, storage.MemberQuery{Group: ""}); len(got) != 0 {
		t.Fatalf("members of the empty group = %v", got)
	}
	if counts, _ := s.GroupScheduleCounts(ctx, ""); len(counts) != 0 {
		t.Fatalf("counts of the empty group = %v", counts)
	}
	if got := members(t, s, storage.MemberQuery{Group: "nope"}); len(got) != 0 {
		t.Fatalf("members of an unknown group = %v", got)
	}

	listed, err := s.ListSchedules(ctx, storage.ScheduleQuery{Group: "g|a", Statuses: []domain.ScheduleStatus{domain.SchedulePaused}})
	if err != nil {
		t.Fatal(err)
	}
	got := ids(listed)
	sort.Strings(got)
	// a1 and a3 were paused while paging; a3#1 is archived.
	if fmt.Sprint(got) != "[a1 a2 a3]" {
		t.Fatalf("listed paused of g|a = %v, want [a1 a2 a3]", got)
	}

	// Moving a schedule to another group and deleting one take
	// them out of the group's index.
	saveIn(t, s, "a1", "g|b", domain.ScheduleActive)
	if err := s.RemoveSchedule(ctx, "a2"); err != nil {
		t.Fatal(err)
	}
	if err := storage.RemoveSchedules(ctx, s, []string{"a4"}); err != nil {
		t.Fatal(err)
	}
	if got := members(t, s, storage.MemberQuery{Group: "g|a"}); fmt.Sprint(got) != "[a3 a3#1]" {
		t.Fatalf("members after move and delete = %v, want [a3 a3#1]", got)
	}
	if got := members(t, s, storage.MemberQuery{Group: "g|b"}); fmt.Sprint(got) != "[a1 b1]" {
		t.Fatalf("members of g|b = %v, want [a1 b1]", got)
	}

	counts, err := s.GroupScheduleCounts(ctx, "g|a")
	if err != nil {
		t.Fatal(err)
	}
	want := map[domain.ScheduleStatus]int64{domain.SchedulePaused: 1, domain.ScheduleArchived: 1}
	if !maps.Equal(counts, want) {
		t.Fatalf("counts = %v, want %v", counts, want)
	}
	if counts, _ := s.GroupScheduleCounts(ctx, "nope"); len(counts) != 0 {
		t.Fatalf("counts of an unknown group = %v", counts)
	}
}

// Purged history leaves the group's index and counts.
func testGroupPurge(t *testing.T, s storage.Storage) {
	ctx := context.Background()
	saveIn(t, s, "live", "g", domain.ScheduleActive)
	saveIn(t, s, "done", "g", domain.ScheduleFinished)

	time.Sleep(5 * time.Millisecond)
	for {
		n, err := s.PurgeHistory(ctx, time.Now(), 100)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	if got := members(t, s, storage.MemberQuery{Group: "g"}); fmt.Sprint(got) != "[live]" {
		t.Fatalf("members after purge = %v, want [live]", got)
	}
	counts, _ := s.GroupScheduleCounts(ctx, "g")
	if !maps.Equal(counts, map[domain.ScheduleStatus]int64{domain.ScheduleActive: 1}) {
		t.Fatalf("counts after purge = %v", counts)
	}
}

func groupJob(id, group string) *domain.Job {
	j := job(id, "sch-"+group)
	j.Group = group
	j.Queue = "gq"
	j.MaxAttempts = 1
	return j
}

func jobIDs(jobs []*domain.Job) []string {
	out := make([]string, len(jobs))
	for i, j := range jobs {
		out[i] = j.ID
	}
	slices.Sort(out)
	return out
}

// Jobs keep their group, saved directly or with a claim, are
// listed by it and counted by status as they run.
func testGroupJobs(t *testing.T, s storage.Storage, deadLetters bool) {
	ctx := context.Background()
	for _, id := range []string{"j1", "j2", "j3", "j4"} {
		if err := s.SaveJob(ctx, groupJob(id, "g")); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SaveJob(ctx, groupJob("other", "h")); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveJob(ctx, groupJob("ungrouped", "")); err != nil {
		t.Fatal(err)
	}
	if counts, _ := s.GroupJobCounts(ctx, ""); len(counts) != 0 {
		t.Fatalf("job counts of the empty group = %v", counts)
	}
	// A job stored with the claim of its schedule's occurrence.
	saveIn(t, s, "sch-g", "g", domain.ScheduleActive)
	if !claimOne(t, s, "sch-g", time.Time{}, time.Now().Add(time.Hour), groupJob("j5", "g")) {
		t.Fatal("claim failed")
	}

	counts, err := s.GroupJobCounts(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(counts, map[domain.JobStatus]int64{domain.StatusPending: 5}) {
		t.Fatalf("counts = %v, want 5 pending", counts)
	}

	leased, err := s.ClaimJobs(ctx, "gq", "w", 7, time.Minute)
	if err != nil || len(leased) != 7 {
		t.Fatalf("claimed %d, %v; want 7", len(leased), err)
	}
	byID := map[string]*domain.Job{}
	for _, l := range leased {
		if l.Job.ID == "j1" && l.Job.Group != "g" {
			t.Fatalf("claimed j1 without its group: %q", l.Job.Group)
		}
		byID[l.Job.ID] = l.Job
	}
	if err := s.AckJobs(ctx, []string{"j1", "j2"}); err != nil {
		t.Fatal(err)
	}
	if deadLetters {
		if _, err := s.FailJob(ctx, byID["j3"], errors.New("boom")); err != nil {
			t.Fatal(err)
		}
	}

	counts, _ = s.GroupJobCounts(ctx, "g")
	want := map[domain.JobStatus]int64{domain.StatusCompleted: 2, domain.StatusProcessing: 3}
	if deadLetters {
		want = map[domain.JobStatus]int64{domain.StatusCompleted: 2, domain.StatusProcessing: 2, domain.StatusDeadLetter: 1}
	}
	// Ungrouped jobs are not a group.
	if counts, _ := s.GroupJobCounts(ctx, ""); len(counts) != 0 {
		t.Fatalf("job counts of the empty group = %v", counts)
	}
	if !maps.Equal(counts, want) {
		t.Fatalf("counts = %v, want %v", counts, want)
	}

	all, err := s.ListJobs(ctx, storage.JobQuery{Group: "g"})
	if err != nil {
		t.Fatal(err)
	}
	if got := jobIDs(all); fmt.Sprint(got) != "[j1 j2 j3 j4 j5]" {
		t.Fatalf("jobs of g = %v", got)
	}
	for _, j := range all {
		if j.Group != "g" {
			t.Fatalf("listed %s with group %q", j.ID, j.Group)
		}
	}
	done, _ := s.ListJobs(ctx, storage.JobQuery{Group: "g", Statuses: []domain.JobStatus{domain.StatusCompleted}})
	if got := jobIDs(done); fmt.Sprint(got) != "[j1 j2]" {
		t.Fatalf("completed jobs of g = %v", got)
	}
	// Schedule and group together.
	both, _ := s.ListJobs(ctx, storage.JobQuery{ScheduleID: "sch-g", Group: "g"})
	if got := jobIDs(both); fmt.Sprint(got) != "[j1 j2 j3 j4 j5]" {
		t.Fatalf("jobs of sch-g in g = %v", got)
	}
	if none, _ := s.ListJobs(ctx, storage.JobQuery{ScheduleID: "sch-g", Group: "h"}); len(none) != 0 {
		t.Fatalf("jobs of sch-g in h = %v", jobIDs(none))
	}

	// A job not yet due is pending, listed and counted.
	later := groupJob("later", "waiting")
	later.RunAt = time.Now().Add(time.Hour)
	if err := s.SaveJob(ctx, later); err != nil {
		t.Fatal(err)
	}
	pending, _ := s.ListJobs(ctx, storage.JobQuery{Group: "waiting", Statuses: []domain.JobStatus{domain.StatusPending}})
	if got := jobIDs(pending); fmt.Sprint(got) != "[later]" {
		t.Fatalf("pending jobs of waiting = %v, want [later]", got)
	}
	if counts, _ := s.GroupJobCounts(ctx, "waiting"); !maps.Equal(counts, map[domain.JobStatus]int64{domain.StatusPending: 1}) {
		t.Fatalf("counts of waiting = %v, want 1 pending", counts)
	}

	// Purged completed jobs are no longer counted.
	time.Sleep(5 * time.Millisecond)
	for {
		n, err := s.PurgeHistory(ctx, time.Now(), 100)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	counts, _ = s.GroupJobCounts(ctx, "g")
	if counts[domain.StatusCompleted] != 0 {
		t.Fatalf("counts after purge = %v, want no completed", counts)
	}
	if left, _ := s.ListJobs(ctx, storage.JobQuery{Group: "g", Statuses: []domain.JobStatus{domain.StatusCompleted}}); len(left) != 0 {
		t.Fatalf("purged jobs still listed: %v", jobIDs(left))
	}
}
