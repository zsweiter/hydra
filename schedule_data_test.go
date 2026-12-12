package hydra

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func startQueue(t *testing.T) (*queue, context.Context) {
	t.Helper()
	q := New(Config{MinWorkers: 1, MaxWorkers: 2, BatchSize: 10, LeaseTTL: time.Minute})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return q, ctx
}

// stopQueue stops q and reports a failure; safe in defer and Cleanup.
func stopQueue(t testing.TB, ctx context.Context, q *queue) {
	t.Helper()
	if err := q.Stop(ctx); err != nil {
		t.Error(err)
	}
}

func upsertHourly(t *testing.T, ctx context.Context, q *queue, id, data string) {
	t.Helper()
	sch := NewJobSchedule(id, "charge", []byte(data), IntervalRule(time.Hour))
	if err := q.UpsertSchedule(ctx, "billing", sch); err != nil {
		t.Fatal(err)
	}
}

func TestChangeScheduleData(t *testing.T) {
	q, ctx := startQueue(t)
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)
	upsertHourly(t, ctx, q, "sub-1", `{"amount":100,"phone":"1"}`)
	before, _ := q.GetSchedule(ctx, "sub-1")

	res, err := q.ChangeScheduleData(ctx, "billing", "sub-1", DataChange{Op: DataPatch, Data: []byte(`{"phone":"2"}`)})
	if err != nil || res.Revision != 2 {
		t.Fatalf("patch: %+v, %v", res, err)
	}
	sch, _ := q.GetSchedule(ctx, "sub-1")
	if string(sch.Data) != `{"amount":100,"phone":"2"}` || Revision(sch) != 2 || sch.Metadata[MetadataDataAction] != "patch" {
		t.Fatalf("data %s revision %d meta %v", sch.Data, Revision(sch), sch.Metadata)
	}
	if !sch.NextRunAt.Equal(*before.NextRunAt) || sch.Status != ScheduleActive || sch.GeneratedJobs != before.GeneratedJobs {
		t.Fatalf("progress changed: %+v, was %+v", sch, before)
	}
	old, _ := q.GetSchedule(ctx, RevisionID("sub-1", 1))
	if old == nil || old.Status != ScheduleArchived || string(old.Data) != `{"amount":100,"phone":"1"}` || sch.Metadata[MetadataPrevious] != old.ID {
		t.Fatalf("revision 1 not archived: %+v", old)
	}

	if _, err := q.ChangeScheduleData(ctx, "billing", "sub-1", DataChange{Op: DataPut, Data: []byte(`{"amount":300}`)}); err != nil {
		t.Fatal(err)
	}
	res, err = q.ChangeScheduleData(ctx, "billing", "sub-1", DataChange{Op: DataRollback, Revision: 1})
	if err != nil || res.Revision != 4 {
		t.Fatalf("rollback: %+v, %v", res, err)
	}
	sch, _ = q.GetSchedule(ctx, "sub-1")
	if string(sch.Data) != `{"amount":100,"phone":"1"}` || sch.Metadata[MetadataRestored] != "1" {
		t.Fatalf("rollback left %s %v", sch.Data, sch.Metadata)
	}

	// The same data again: no revision.
	res, err = q.ChangeScheduleData(ctx, "billing", "sub-1", DataChange{Op: DataPut, Data: sch.Data})
	if err != nil || res.Revision != 4 {
		t.Fatalf("same data: %+v, %v", res, err)
	}
}

func TestChangeScheduleDataErrors(t *testing.T) {
	q, ctx := startQueue(t)
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)
	upsertHourly(t, ctx, q, "bin", "\x08\x96")
	upsertHourly(t, ctx, q, "gone", `{}`)
	if err := q.CancelSchedule(ctx, "billing", "gone"); err != nil {
		t.Fatal(err)
	}
	versioned := NewJobSchedule("ver", "charge", []byte(`{}`), IntervalRule(time.Hour))
	versioned.Version = 10
	if err := q.UpsertSchedule(ctx, "billing", versioned); err != nil {
		t.Fatal(err)
	}

	put := DataChange{Op: DataPut, Data: []byte(`{"a":1}`)}
	for name, c := range map[string]struct {
		queue QueueName
		id    string
		ch    DataChange
		want  error
	}{
		"unknown":        {"billing", "nope", put, ErrScheduleNotFound},
		"other queue":    {"emails", "bin", put, ErrScheduleNotFound},
		"cancelled":      {"billing", "gone", put, ErrScheduleEnded},
		"no previous":    {"billing", "bin", DataChange{Op: DataRollback}, ErrRevisionNotFound},
		"never made":     {"billing", "bin", DataChange{Op: DataRollback, Revision: 5}, ErrRevisionNotFound},
		"no version":     {"billing", "ver", put, ErrVersionRequired},
		"older version":  {"billing", "ver", DataChange{Op: DataPut, Data: []byte(`{}`), Version: 10}, ErrStaleVersion},
		"patch not json": {"billing", "bin", DataChange{Op: DataPatch, Data: []byte(`{"a":1}`)}, nil},
	} {
		_, err := q.ChangeScheduleData(ctx, c.queue, c.id, c.ch)
		if err == nil || (c.want != nil && !errors.Is(err, c.want)) {
			t.Errorf("%s: err %v, want %v", name, err, c.want)
		}
	}

	if _, err := q.ChangeScheduleData(ctx, "billing", "ver", DataChange{Op: DataPut, Data: []byte(`{"a":1}`), Version: 11}); err != nil {
		t.Fatalf("newer version: %v", err)
	}
	if sch, _ := q.GetSchedule(ctx, "ver"); sch.Version != 11 {
		t.Fatalf("version %d, want 11", sch.Version)
	}
}

// ApplyNext leaves the jobs already generated as they are;
// ApplyInstant rewrites those no worker has taken, and the
// worker runs them with the new data.
func TestChangeScheduleDataApply(t *testing.T) {
	q, ctx := startQueue(t)
	var mu sync.Mutex
	var ran []string
	q.Handle("billing", func(_ context.Context, job *Job) error {
		mu.Lock()
		ran = append(ran, string(job.Data))
		mu.Unlock()
		return nil
	})
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)
	if err := q.Pause(ctx, "billing"); err != nil {
		t.Fatal(err)
	}

	sch := NewJobSchedule("sub-1", "charge", []byte("v1"), IntervalRule(50*time.Millisecond))
	sch.MaxJobs = 3
	if err := q.UpsertSchedule(ctx, "billing", sch); err != nil {
		t.Fatal(err)
	}
	pending := func() []*Job {
		jobs, _ := q.ListJobs(ctx, JobQuery{ScheduleID: "sub-1"})
		return jobs
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(pending()) < 3 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := len(pending()); n != 3 {
		t.Fatalf("%d jobs generated, want 3", n)
	}

	// The schedule finished: a data change is refused.
	if _, err := q.ChangeScheduleData(ctx, "billing", "sub-1", DataChange{Op: DataPut, Data: []byte("v2")}); !errors.Is(err, ErrScheduleEnded) {
		t.Fatalf("finished schedule: err %v, want ErrScheduleEnded", err)
	}

	// Another one, still running.
	sch = NewJobSchedule("sub-2", "charge", []byte("v1"), IntervalRule(50*time.Millisecond))
	if err := q.UpsertSchedule(ctx, "billing", sch); err != nil {
		t.Fatal(err)
	}
	waitJobs := func(id string, n int) []*Job {
		deadline := time.Now().Add(5 * time.Second)
		for {
			jobs, _ := q.ListJobs(ctx, JobQuery{ScheduleID: id})
			if len(jobs) >= n || time.Now().After(deadline) {
				return jobs
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitJobs("sub-2", 2)
	if err := q.PauseSchedule(ctx, "billing", "sub-2"); err != nil {
		t.Fatal(err)
	}

	if _, err := q.ChangeScheduleData(ctx, "billing", "sub-2", DataChange{Op: DataPut, Data: []byte("v2")}); err != nil {
		t.Fatal(err)
	}
	for _, j := range waitJobs("sub-2", 0) {
		if string(j.Data) != "v1" {
			t.Fatalf("ApplyNext rewrote job %s: %s", j.ID, j.Data)
		}
	}

	res, err := q.ChangeScheduleData(ctx, "billing", "sub-2", DataChange{Op: DataPut, Data: []byte("v3"), Apply: ApplyInstant})
	jobs := waitJobs("sub-2", 0)
	if err != nil || res.Rewritten != len(jobs) || res.Revision != 3 {
		t.Fatalf("instant: %+v, %v; want the %d jobs rewritten in revision 3", res, err, len(jobs))
	}
	for _, j := range jobs {
		if string(j.Data) != "v3" {
			t.Fatalf("job %s kept %s", j.ID, j.Data)
		}
	}

	if err := q.Resume(ctx, "billing"); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(ran)
		mu.Unlock()
		if n >= 3+len(jobs) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	v3 := 0
	for _, d := range ran {
		if d == "v3" {
			v3++
		}
	}
	if v3 != len(jobs) {
		t.Fatalf("ran %v, want the %d jobs of sub-2 with v3", ran, len(jobs))
	}
}

// ApplyInstant stops a job running with the old data: its
// context is cancelled with ErrJobDataChanged, and it runs again
// with the new data, without counting an attempt.
func TestChangeScheduleDataStopsRunningJob(t *testing.T) {
	q, ctx := startQueue(t)
	type run struct {
		data     string
		attempts int
		cause    error
	}
	runs := make(chan run, 4)
	done := make(chan struct{})
	q.Handle("billing", func(jctx context.Context, job *Job) error {
		if string(job.Data) == "v1" {
			select {
			case <-jctx.Done():
			case <-done:
			}
			runs <- run{string(job.Data), job.Attempts, context.Cause(jctx)}
			return errors.New("stopped")
		}
		runs <- run{string(job.Data), job.Attempts, nil}
		return nil
	})
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)
	defer close(done) // before Stop: a handler still waiting returns

	sch := NewJobSchedule("sub-1", "charge", []byte("v1"), soon())
	if err := q.UpsertSchedule(ctx, "billing", sch); err != nil {
		t.Fatal(err)
	}
	waitRunning(t, ctx, q, "sub-1")

	res, err := q.ChangeScheduleData(ctx, "billing", "sub-1", DataChange{Op: DataPut, Data: []byte("v2"), Apply: ApplyInstant})
	if err != nil || res.Interrupted != 1 {
		t.Fatalf("change: %+v, %v; want the running job interrupted", res, err)
	}

	first, second := <-runs, <-runs
	if first.data != "v1" || !errors.Is(first.cause, ErrJobDataChanged) {
		t.Fatalf("first run %+v, want v1 cancelled with ErrJobDataChanged", first)
	}
	if second.data != "v2" || second.attempts != 0 {
		t.Fatalf("second run %+v, want v2 without an attempt counted", second)
	}
	waitCompleted(t, ctx, q, "sub-1", "v2")
}

// A handler that ignores its context and succeeds completes,
// recorded with the data it ran with, and does not run again.
func TestChangeScheduleDataRunningJobCompletes(t *testing.T) {
	q, ctx := startQueue(t)
	release := make(chan struct{})
	var mu sync.Mutex
	var ran []string
	q.Handle("billing", func(_ context.Context, job *Job) error {
		<-release // ignores its context
		mu.Lock()
		ran = append(ran, string(job.Data))
		mu.Unlock()
		return nil
	})
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer stopQueue(t, ctx, q)
	var once sync.Once
	defer once.Do(func() { close(release) })

	sch := NewJobSchedule("sub-1", "charge", []byte("v1"), soon())
	if err := q.UpsertSchedule(ctx, "billing", sch); err != nil {
		t.Fatal(err)
	}
	waitRunning(t, ctx, q, "sub-1")
	if _, err := q.ChangeScheduleData(ctx, "billing", "sub-1", DataChange{Op: DataPut, Data: []byte("v2"), Apply: ApplyInstant}); err != nil {
		t.Fatal(err)
	}
	once.Do(func() { close(release) })

	waitCompleted(t, ctx, q, "sub-1", "v1")
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(ran) != 1 || ran[0] != "v1" {
		t.Fatalf("ran %v, want once with v1", ran)
	}
}

// soon is a rule firing once in a moment and then hourly: the
// schedule stays active, so its data can change.
func soon() ScheduleRule {
	return IntervalRule(time.Hour).WithStartAt(time.Now().Add(100 * time.Millisecond))
}

func waitRunning(t *testing.T, ctx context.Context, q *queue, id string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		jobs, _ := q.ListJobs(ctx, JobQuery{ScheduleID: id, Statuses: []JobStatus{StatusProcessing}})
		if len(jobs) == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no job of %s running", id)
}

func waitCompleted(t *testing.T, ctx context.Context, q *queue, id, data string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var jobs []*Job
	for time.Now().Before(deadline) {
		jobs, _ = q.ListJobs(ctx, JobQuery{ScheduleID: id})
		if len(jobs) == 1 && jobs[0].Status == StatusCompleted {
			if string(jobs[0].Data) != data || jobs[0].Attempts != 0 {
				t.Fatalf("completed with %q after %d attempts, want %q and none", jobs[0].Data, jobs[0].Attempts, data)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("job of %s not completed: %+v", id, jobs)
}
