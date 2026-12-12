# Hydra

Hydra is a lightweight background job processing library for Go.
It provides a simple API for submitting jobs, scheduling recurring work,
and registering workers — while keeping scheduling, retries, elasticity,
and storage concerns internal.

**Design:** idle-first actors, signal-based wakeup, zero CPU when idle.

## Features

- Simple producer/consumer API
- Immediate and delayed jobs
- Recurring jobs (cron, RRULE, fixed interval)
- Exponential backoff retries
- Elastic worker pool (signal-based scaling)
- Misfire policies (skip, run-once, catch-up)
- Queue-based workload isolation
- Groups of schedules and jobs: pause, resume, cancel or delete them together, and count them by status
- Optional HTTP gateway (`gateway/http`): run a queue as a microservice, or take hydra-scheduler definitions over HTTP instead of from the broker (`-http` images), authenticated and authorized as NATS does
- Idempotency support
- Dead-letter queue
- Pluggable storage (in-memory default, SQLite, Redis/Valkey/Dragonfly, PostgreSQL)
- Zero CPU consumption when idle

## Installation

```bash
go get github.com/zsweiter/hydra
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "time"

    "github.com/zsweiter/hydra"
)

func main() {
    q := hydra.New(hydra.Config{
        MinWorkers: 1,
        MaxWorkers: 4,
        BatchSize:  10,
        LeaseTTL:   time.Minute,
    })

    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()

    q.Handle("emails", func(ctx context.Context, job *hydra.Job) error {
        fmt.Printf("Processing: %s\n", job.Name)
        return nil
    })

    if err := q.Start(ctx); err != nil {
        panic(err)
    }
    defer q.Stop(ctx)

    q.Submit(ctx, "emails", hydra.NewJob("", "welcome-email", []byte("hello"), nil))

    <-ctx.Done()
}
```

## Jobs

### Submit a job

```go
job := hydra.NewJob("", "send-report", payload, nil)
q.Submit(ctx, "reports", job)
```

If `id` is empty, an ULID is generated automatically on submit.

### Delayed job

```go
job := hydra.NewJob("", "nightly-task", payload, nil)
job.RunAt = time.Now().Add(5 * time.Minute)
q.Submit(ctx, "tasks", job)
```

### Custom retry policy

```go
job := hydra.NewJob("", "flaky-op", payload, nil)
job.MaxAttempts = 5
job.Backoff = hydra.BackoffPolicy{
    Type:   hydra.BackoffExponential,
    BaseMs: 200,
    MaxMs:  30_000,
}
q.Submit(ctx, "ops", job)
```

### Idempotent job

```go
job := hydra.NewJob("my-unique-id", "deduped-op", payload, nil)
job.IdempotencyKey = "process-invoice-42"
q.Submit(ctx, "invoices", job)
```

### Remove a pending job

```go
q.RemoveJob(ctx, "emails", "01ARZ3NDEKTSV4RRFFQ69G5FAV")
```

Only a job of that queue, pending or scheduled: `storage.ErrJobNotFound` and
`storage.ErrJobNotRemovable` tell the two refusals apart.

## Schedules

### Cron schedule

```go
schedule := hydra.NewJobSchedule("my-unique-id", "hourly-cleanup", payload,
    hydra.CronRule("0 * * * *"),
)
q.UpsertSchedule(ctx, "tasks", schedule)
```

### RRULE schedule

```go
schedule := hydra.NewJobSchedule("my-unique-id", "weekly-report", payload,
    hydra.RRuleRule("FREQ=WEEKLY;BYDAY=MO"),
)
q.UpsertSchedule(ctx, "reports", schedule)
```

### One-shot schedule

```go
schedule := hydra.NewJobSchedule("my-unique-id", "trial-ends", payload,
    hydra.OnceRule(time.Now().Add(14 * 24 * time.Hour)),
)
q.UpsertSchedule(ctx, "billing", schedule)
```

### Offset and timezone

`WithOffset` shifts every occurrence, and the offset can be negative. For
example, a reminder can fire five minutes before 09:00. `WithTimezone`
evaluates cron and RRULE expressions in an IANA zone:

```go
hydra.CronRule("0 9 * * *").WithTimezone("America/Santiago").WithOffset(-5 * time.Minute)
```

The rule can name its zone too: an RRULE `DTSTART;TZID=…`, a cron
`CRON_TZ=…`. A zone given only there becomes the schedule's `Timezone`, and two
different zones fail with `hydra.ErrZoneConflict`. An RRULE `DTSTART` or
`UNTIL` without zone is read in `Timezone` (UTC by default), not in UTC
regardless; see the table in [docs/CONTRACT.md](docs/CONTRACT.md#recurrence-attributes).

Cron and RRULE times are local times all year (08:00 in summer and in
winter). When the clocks change, a local time that does not exist fires once,
at the instant it would have had, and one that repeats fires once. An interval
is a duration and drifts an hour against the clock on those days: use cron or
RRULE for clock times. Zone rules come from the host's database
(`/usr/share/zoneinfo`), `ZONEINFO`, or the copy embedded with
`-tags timetzdata`; a stored next occurrence computed with older rules fires at
the corrected time.

Upserting a schedule again with an unchanged rule keeps its progress
(`GeneratedJobs`, `NextRunAt`), so replaying a definition does not restart
it. Occurrences missed while the process was down are handled by the
schedule's `MisfirePolicy` on restart.

### Fixed interval

```go
schedule := hydra.NewJobSchedule("my-unique-id", "heartbeat", payload,
    hydra.IntervalRule(30*time.Second),
)
q.UpsertSchedule(ctx, "monitoring", schedule)
```

### Add start time or end time

```go
schedule := hydra.NewJobSchedule("my-unique-id", "heartbeat", payload,
    hydra.IntervalRule(30*time.Second).WithStartAt(time.Now().UTC()).WithEndAt(time.Now().UTC().Add(12 * time.Hour))
)
q.UpsertSchedule(ctx, "monitoring", schedule)
```

### Max jobs limit

```go
schedule := hydra.NewJobSchedule("my-unique-id", "limited-task", payload,
    hydra.IntervalRule(time.Second),
)
schedule.MaxJobs = 10
q.UpsertSchedule(ctx, "tasks", schedule)
```

### Misfire policy

```go
schedule := hydra.NewJobSchedule("my-unique-id", "catchup-task", payload,
    hydra.IntervalRule(time.Minute),
)
schedule.MisfirePolicy = hydra.MisfireCatchUp
q.UpsertSchedule(ctx, "tasks", schedule)
```

`MisfireSkip` drops occurrences missed while hydra was down, `MisfireRunOnce`
fires one job for them, and `MisfireCatchUp` replays every one of them, in
order.

A long downtime can leave a catch-up schedule thousands of occurrences behind.
They are replayed in batches of `Config.CatchUpBatch` (default 100) per
storage write, never as one huge write:

- **In order.** Each batch continues where the previous one stopped. The
  position is persisted, so a restart, or another instance, resumes there
  without losing or repeating an occurrence.
- **Time sliced.** On-time occurrences go first. A backlog gets one batch
  between them, so it never delays them by more than one batch.
- **By importance.** Among schedules behind, the lowest `Priority` value
  catches up first (the same order jobs are claimed in). Schedules with the
  same priority are interleaved in the order their occurrences were due.

### Pause / Resume / Cancel / Remove

```go
q.PauseSchedule(ctx, "tasks", scheduleID)
q.ResumeSchedule(ctx, "tasks", scheduleID) // continues after now: paused occurrences are skipped
q.CancelSchedule(ctx, "tasks", scheduleID) // kept as history with status cancelled
q.RemoveSchedule(ctx, "tasks", scheduleID) // removed for good
```

### Groups

A schedule or a job can belong to a group (a tenant, a campaign, a batch of
work): to pause, resume, cancel or delete all its schedules at once, and to
see how its jobs went. Jobs generated by a schedule take its group.

```go
sch := hydra.NewJobSchedule("", "reminder", data, hydra.CronRule("0 9 * * *"))
sch.Group = "tenant-7"
q.UpsertSchedule(ctx, "reminders", sch)
q.Submit(ctx, "imports", hydra.Job{Data: row, Group: "import-2026-12-11"})

n, err := q.PauseGroup(ctx, "tenant-7")  // every active schedule of the group
n, err = q.ResumeGroup(ctx, "tenant-7")  // those PauseGroup paused, not those paused one by one
n, err = q.CancelGroup(ctx, "tenant-7")  // cancelled, kept as history
n, err = q.RemoveGroup(ctx, "tenant-7")  // removed for good

stats, _ := q.GroupStats(ctx, "import-2026-12-11")
// stats.Jobs[hydra.StatusCompleted], stats.Jobs[hydra.StatusDeadLetter], ...
// stats.Schedules[hydra.ScheduleActive], ...
failed, _ := q.ListJobs(ctx, hydra.JobQuery{Group: "import-2026-12-11", Statuses: []hydra.JobStatus{hydra.StatusDeadLetter}})
```

A group operation changes the schedules in the group when it runs, page by
page. Schedules saved with a `Version` are left out and reported with
`ErrStaleVersion`: their versions belong to the producer ordering them. A
group name is at most 255 bytes, without whitespace or control characters;
the empty group is no group.

### Change only the data

`ChangeScheduleData` changes what a schedule's jobs carry and nothing else:
its rule, progress and state stay as they are.

```go
// Replace the data, merge a JSON Merge Patch (RFC 7386) into it, or restore a
// former revision's.
res, err := q.ChangeScheduleData(ctx, "billing", "sub-42", hydra.DataChange{
    Op:    hydra.DataPatch,
    Data:  []byte(`{"plan":"business","amount":29990}`),
    Apply: hydra.ApplyInstant, // the jobs already generated get the new data too
})
// res.Revision: 2. res.Rewritten: pending jobs rewritten. res.Interrupted: running jobs stopped.

q.ChangeScheduleData(ctx, "billing", "sub-42", hydra.DataChange{Op: hydra.DataRollback}) // revision 1's data
```

| `Apply`               | Jobs already generated                                                                                                                       |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `ApplyNext` (default) | Keep their data; occurrences generated from now on carry the new one                                                                         |
| `ApplyInstant`        | Those no worker has taken (waiting to run or to be retried) are rewritten too, and those running are stopped and run again with the new data |

Each change archives the current revision as `<id>#<n>` (status `archived`)
and makes revision n+1, recorded in the metadata as `hydra.revision`, which
every job copies. A rollback restores any revision still kept (`HistoryTTL`)
as a new revision. Changes on one instance apply in turn; across instances the
last written wins, unless they carry a `Version` (required once the schedule
has one). An occurrence generated at the very moment of the change may still
carry the previous data.

With `ApplyInstant`, a running job's context is cancelled with cause
`hydra.ErrJobDataChanged`. If its handler returns an error, the job runs again
with the new data, without counting an attempt; a handler that ignores its
context and succeeds completes, recorded with the data it ran with. Jobs
running on this instance stop at once, those on other instances at their next
lease extension (every `LeaseTTL/3`), so `Interrupted` counts jobs told to
stop, not jobs stopped. Until it runs again, an interrupted job still shows
the data it runs with:

```go
q.Handle("billing", func(ctx context.Context, job *hydra.Job) error {
    if err := charge(ctx, job.Data); err != nil {
        if errors.Is(context.Cause(ctx), hydra.ErrJobDataChanged) {
            // Stopped for new data: it runs again, nothing to report.
        }
        return err
    }
    return nil
})
```

Stopping only helps before the work is done: a handler should check its
context before the step that cannot be undone (charging), not after.

### History

```go
done, _ := q.ListSchedules(ctx, hydra.ScheduleQuery{
    Statuses: []hydra.ScheduleStatus{hydra.ScheduleFinished, hydra.ScheduleCancelled},
    Limit:    50,
})
occurrences, _ := q.ListJobs(ctx, hydra.JobQuery{ScheduleID: scheduleID, Limit: 50})
grouped, _ := q.ListJobs(ctx, hydra.JobQuery{Group: "tenant-7", Limit: 50})
```

History grows with every occurrence. Set `HistoryTTL` to delete completed
jobs and ended schedules older than it; every instance purges in small
batches.

### Over HTTP

The `gateway/http` module serves a queue over HTTP: its schedules, groups,
jobs and dead letters, for producers in other processes or languages, with the
workers in the same process. Requests authenticate with NATS credentials
(users, tokens, NKeys, `.creds`, client certificates) and need the NATS publish
permissions of what they do. Not importing it leaves it out of the binary.

```go
import httpgateway "github.com/zsweiter/hydra/gateway/http"

cfg, _ := httpgateway.LoadAuthConfig("auth.json") // nats-server's field names
auth, _ := httpgateway.NewAuthenticator(*cfg)
gw, _ := httpgateway.New(httpgateway.FromQueue(q), httpgateway.WithAuthenticator(auth))
http.ListenAndServe(":8080", gw)
```

```sh
curl -u app:secret -X PUT localhost:8080/v1/queues/emails/schedules/digest \
  -d '{"rule":{"type":"cron","expression":"0 9 * * *"},"data":{"to":"team"}}'
```

Other Go programs call it with `gateway/client` (package `client`, imported as
`hydra_client`: `scheduler, err := hydra_client.Connect(ctx, ...)`),
with the same NATS credentials. Given the broker too, it pings the gateway
(`GET /v1/ping`) and publishes on NATS when there is none, so the same code
works with hydra-scheduler's standard and `-http` images; other languages generate a client from its
OpenAPI 3.1 description (`GET /v1/openapi.json`). See
[docs/GATEWAY.md](docs/GATEWAY.md), [examples/gateway](examples/gateway/main.go)
and [examples/client](examples/client), a producer and a consumer with the client.

## Workers

### Register a worker

```go
q.Handle("emails", func(ctx context.Context, job *hydra.Job) error {
    return sendEmail(job)
})
```

Multiple workers can be registered for the same queue;
jobs are distributed in round-robin fashion.

### Direct delivery

A queue fed by schedules can take its occurrences as soon as they are due,
in batches, before anything is stored:

```go
q.HandleDirect("reminders", func(ctx context.Context, jobs []*hydra.Job) []error {
    return push.SendAll(ctx, jobs) // one error per job, nil when all were sent
})
q.Handle("reminders", sendOne) // the fallback for those that failed
```

A delivered occurrence costs one write (the claim that advances its
schedule) instead of three (store the job, lease it, acknowledge it), and
no worker round trip. An occurrence that fails is stored with the claim and
retried by the queue's worker as usual. Delivery must be idempotent: an
occurrence whose claim fails after delivery, or fired by two instances while
shards move, is delivered again. Key it by `ScheduleID` and
`MetadataScheduledFor`.

### Scheduler only

When occurrences only need to be delivered somewhere (a broker, a webhook)
and you want no job queue at all, package `scheduling` runs the scheduler on
its own, on a `storage.ScheduleStore`:

```go
svc, _ := scheduling.New(scheduling.Config{
    Store: store,
    Deliver: func(ctx context.Context, occurrences []*domain.Job) []error {
        return send(ctx, occurrences) // one error per occurrence
    },
})
svc.Start(ctx)
```

Nothing but the schedules is stored. An occurrence is claimed once `Deliver`
succeeded for it; one that failed is delivered again with exponential backoff,
and its schedule does not advance meanwhile. hydra-scheduler is built on it.

### Error handling

- Return `nil` → job is acknowledged and removed.
- Return an error → job is retried with backoff.
- Return `&hydra.RetryableError{Err: err}` → forced retry.
- Max attempts exceeded → job moves to dead-letter queue.
- Panics are recovered and treated as failures.

## Queue lifecycle

```go
if err := q.Start(ctx); err != nil { ... }
defer q.Stop(ctx)
```

`Start` performs:

1. Recover orphaned leases
2. Load active schedules into the scheduler
3. Start worker pool
4. Start dispatcher
5. Start scheduler

`Stop` performs a graceful shutdown in reverse order.

### Pause / Resume queue

```go
q.Pause(ctx, "emails")  // stops dispatching jobs for this queue
q.Resume(ctx, "emails") // resumes dispatching
```

## Configuration

```go
type Config struct {
    MinWorkers       int           // default: 1
    MaxWorkers       int           // default: 16
    ScaleUpThreshold float64       // channel occupancy (0.0–1.0) to trigger scale-up; default 0.25
    ScaleDownIdle    time.Duration // default: 10s
    BatchSize        int           // default: 10
    LeaseTTL         time.Duration // default: 30s
    MaxRetries       int           // default: 3
    SyncInterval     time.Duration // 0 = single instance (default); see Running several instances
    CatchUpBatch     int           // occurrences replayed per write by a catch-up schedule; default 100
    ScheduleWindow      time.Duration // how far ahead schedules are held in memory; default 1m
    ScheduleWindowLimit int           // schedules loaded at most per window; default 10000
    FireBatch        int           // due schedules fired together; default 512
    ClaimConcurrency int           // concurrent claim round trips per batch; default 4
    HistoryTTL       time.Duration // delete completed jobs and ended schedules older than this; 0 keeps them (default)
    Logger           logger.Logger
    Storage          storage.Storage // default: in-memory
}
```

### Running several instances

Several instances can share a Redis (Valkey, Dragonfly) or PostgreSQL store.
Each schedule occurrence is
claimed atomically: one storage operation advances `NextRunAt` with a
compare-and-swap and persists the generated jobs. Exactly one instance
generates each occurrence, and none is lost if an instance crashes.

Paused queues are stored as well, so `Pause` applies to every instance.
While a handler runs, its lease is extended automatically, so a long job is
not recovered and run twice.

Set `SyncInterval` (for example `5 * time.Second`) on every instance. With
it, each instance periodically:

- renews its membership and takes its share of the schedules,
- picks up schedules created or changed by the other instances,
- recovers jobs whose lease expired because their instance died,
- checks for jobs submitted elsewhere.

### Scaling

The scheduler keeps in memory only the schedules due within
`ScheduleWindow` (one minute by default), and without their payload: about
320 bytes per schedule, so a million due within the same minute take some
300 MB. Every 30 seconds it extends the window with the schedules that
entered it, without reloading those it holds. If more than
`ScheduleWindowLimit` are due at once, the rest arrive as the first ones fire.

Due schedules fire in batches of `FireBatch`: their payloads are loaded in
one round trip, their occurrences delivered (see
[Direct delivery](#direct-delivery)), and their claims written in
`ClaimConcurrency` concurrent round trips. A peak of a million reminders at
09:00 therefore costs a few thousand round trips, not millions. Each claim
is still atomic on its own.

Instances that share a storage split the schedules. Each schedule belongs to
one of 256 shards (a stable hash of its id). The live instances, tracked with
heartbeats in the storage, divide the shards between them by rendezvous
hashing. Each instance loads and fires only its own shards, so adding
instances spreads both the load and the memory. Every sync, an instance loads
only the schedules of its window changed since the previous one.

When an instance joins or leaves, the shards are redistributed on the next
sync. Only the shards the newcomer takes, or the leaver had, move (about 1/n
of them); the others keep their windows. An instance that stops cleanly hands over its shards immediately. A
crashed one hands them over once its heartbeat expires (three sync
intervals). While membership changes, two instances may briefly own the same
shard. The atomic claim still generates each occurrence only once.

### Performance

Measured on one laptop (i5-12500H), stores in local Docker containers,
NATS JetStream with file storage. Treat them as orders of magnitude.

A peak of reminders due at the same second (100,000 unless noted), defined
through NATS and fired by two `hydra-scheduler` instances (about 110 MB of
memory each at a million). Measured before the binary moved to the CloudEvents
binary contract and batched definition writes:

| Store                    | Definitions ingested | Peak published (first → last) | Duplicates |
| ------------------------ | -------------------- | ----------------------------- | ---------- |
| Valkey 9                 | 100,000 in 10 s      | +16 ms → +4.5 s               | 0          |
| PostgreSQL 17            | 100,000 in 7.6 s     | +11 ms → +2.7 s               | 0          |
| PostgreSQL 17, 1,000,000 | 1,000,000 in 80 s    | +15 ms → +22.9 s              | 0          |

Per occurrence, the scheduler alone on each store (`make bench-stores`,
`FirePeakDirect`: payload load, direct delivery and batched claims), against
the path before batching and direct delivery (claim the occurrence, then
claim and acknowledge its job):

| Store         | Before  | Now   |
| ------------- | ------- | ----- |
| SQLite (file) | ~620 µs | 28 µs |
| Valkey        | ~670 µs | 42 µs |
| Dragonfly     | ~1.4 ms | 48 µs |
| PostgreSQL    | ~5.2 ms | 26 µs |

The scheduler with the memory store fires about 400,000 occurrences per second
and holds about 320 bytes per schedule in its window (`make loadtest`).

## Storage

Hydra abstracts persistence behind the `storage.Storage` interface.
The default is in-memory (suitable for development and testing).

Each backend is a separate Go module — you import only the one you need.

### Interface

```go
import "github.com/zsweiter/hydra/storage"

type Storage interface {
    // Jobs
    SaveJob(ctx context.Context, job *domain.Job) error
    RemoveJob(ctx context.Context, queue domain.QueueName, jobID string) error
    ClaimJobs(ctx context.Context, queue domain.QueueName, workerID string, n int, ttl time.Duration) ([]LeasedJob, error)
    AckJobs(ctx context.Context, jobIDs []string) error // completed jobs are kept as history
    ExtendLease(ctx context.Context, jobID string, ttl time.Duration) error
    FailJob(ctx context.Context, job *domain.Job, failErr error) (FailResult, error)

    // Queue management
    ReadyQueues(ctx context.Context) ([]domain.QueueName, error)
    PromoteScheduled(ctx context.Context, now time.Time, limit int) (int, error)
    RecoverOrphaned(ctx context.Context, before time.Time) (int, error)

    // Schedules
    SaveSchedule(ctx context.Context, schedule *domain.JobSchedule) error // ErrStaleVersion on an older Version
    RemoveSchedule(ctx context.Context, scheduleID string) error
    // Active schedules of the window, without payload, for the given shards.
    LoadDueSchedules(ctx context.Context, q DueQuery) ([]*domain.JobSchedule, error)
    LoadSchedules(ctx context.Context, ids []string) ([]*domain.JobSchedule, error)
    LoadSchedule(ctx context.Context, scheduleID string) (*domain.JobSchedule, error)
    UpdateScheduleStatus(ctx context.Context, scheduleID string, status domain.ScheduleStatus) error
    // A batch of claims, each an atomic compare-and-swap of NextRunAt plus its jobs.
    ClaimOccurrences(ctx context.Context, claims []Claim) ([]bool, error)

    // History
    ListSchedules(ctx context.Context, q ScheduleQuery) ([]*domain.JobSchedule, error)
    ListJobs(ctx context.Context, q JobQuery) ([]*domain.Job, error) // by schedule, group or both
    PurgeHistory(ctx context.Context, before time.Time, limit int) (int, error)

    // Groups: members in ID order, and counts by status
    GroupMembers(ctx context.Context, q MemberQuery) ([]string, error)
    GroupScheduleCounts(ctx context.Context, group string) (map[domain.ScheduleStatus]int64, error)
    GroupJobCounts(ctx context.Context, group string) (map[domain.JobStatus]int64, error)

    // Cluster membership: registers the instance, returns the live ones
    Heartbeat(ctx context.Context, instanceID string, ttl time.Duration) ([]string, error)

    // Queue pause, shared by every instance
    SetQueuePaused(ctx context.Context, queue domain.QueueName, paused bool) error
    PausedQueues(ctx context.Context) ([]domain.QueueName, error)

    // Dead-letter
    ListDLQ(ctx context.Context, queue domain.QueueName) ([]DeadLetter, error)
    RequeueDLQ(ctx context.Context, jobID string) error

    // Metadata
    NextScheduledAt(ctx context.Context) (time.Time, error)
    Stats(ctx context.Context) (Stats, error)
    Close() error
}
```

A store may also implement `storage.PendingJobDataUpdater` and
`storage.RunningJobInterrupter`, which `ApplyInstant` needs to rewrite pending
jobs and stop running ones (every bundled store does; `ChangeScheduleData`
with `ApplyInstant` fails on a store missing either), and the optional
interfaces documented in `storage`.

`storage/storagetest` checks an implementation against what the scheduler
expects (`storagetest.Run`) and benchmarks it (`storagetest.Bench`); every
bundled store runs both.

### SQLite

Uses `mattn/go-sqlite3` (CGo). WAL mode with busy timeout.

```go
import (
    "github.com/zsweiter/hydra"
    "github.com/zsweiter/hydra/storage/sqlite"
)

func main() {
    store, err := sqlite.New("file:test.db?mode=memory")             // file path
    if err != nil { panic(err) }

    q := hydra.New(hydra.Config{Storage: store})
    // ...
}
```

SQLite connection string supports query parameters:

```go
store, _ := sqlite.New("file:hydra.db?mode=memory&cache=shared")
```

### Redis, Valkey and Dragonfly

Uses `go-redis/v9` and runs on Redis, Valkey and Dragonfly (tested against
Valkey 9 and Dragonfly 1.34). Every Lua script declares the keys it touches,
as Dragonfly requires. Accepts any `redis.UniversalClient`: a single node,
Sentinel failover or a Redis (Valkey) Cluster.

Every key starts with `{hydra}:`. The braces are a cluster hash tag: all the
keys of one deployment share a slot, so its scripts and transactions run on a
cluster, on the node owning that slot. Deployments with different prefixes
(`redis.WithPrefix`) spread over the cluster's nodes.

Occurrences are claimed by a Lua script, without `WATCH`, and a batch of
claims goes in one pipeline.

```go
import (
    "github.com/redis/go-redis/v9"
    "github.com/zsweiter/hydra"
    "github.com/zsweiter/hydra/storage/redis"
)

func main() {
    store := redis.New(redis.Options{
        Addr: "localhost:6379",
        DB:   0,
    })

	// Or use custom connection
    // store := redis.Use(rdb) // rdb instance of redis library
    q := hydra.New(hydra.Config{Storage: store})
    // ...
}
```

With Sentinel, or a cluster:

```go
rdb := goredis.NewFailoverClient(&goredis.FailoverOptions{
    MasterName:    "mymaster",
    SentinelAddrs: []string{":26379"},
})
store := redis.Use(rdb)

cluster := goredis.NewClusterClient(&goredis.ClusterOptions{Addrs: []string{":7000", ":7001", ":7002"}})
store = redis.Use(cluster, redis.WithPrefix("billing"))
```

Valkey and Redis persist with RDB snapshots by default, so a crash loses the
writes since the last one. Enable AOF (`appendonly yes`, `appendfsync
everysec`) to lose at most a second.

### PostgreSQL

Uses `jackc/pgx/v5` natively (pure Go, no CGo): a connection pool,
statements prepared once per connection, and batches that send several
statements in one round trip. Several instances can share one database. Jobs
are claimed with `FOR UPDATE SKIP LOCKED` and leased in the same statement; a
batch of occurrences is claimed, with its jobs, in one round trip. The schema
(tables prefixed `ha_`) is created on start, under an advisory lock so
instances starting together do not race. Its hot indexes are partial: they
hold only pending jobs and active schedules, however large the history grows.

```go
import "github.com/zsweiter/hydra/storage/postgres"

store, err := postgres.New("postgres://user:pass@localhost:5432/hydra?sslmode=disable&pool_max_conns=16")
if err != nil { panic(err) }
q := hydra.New(hydra.Config{Storage: store, SyncInterval: 5 * time.Second})

// Or reuse a *pgxpool.Pool:
// store, err := postgres.Use(pool)
```

`postgres.WithRelaxedCommit()` commits leases, acknowledgements, retries,
heartbeats and purges without waiting for the WAL flush
(`synchronous_commit = off`), which makes them several times faster. A
database crash may lose the last few hundred milliseconds of them, so some
jobs run again, as after an instance crash. Schedules, claims and new jobs
always wait for the flush.

### Custom backend

Implement the `storage.Storage` interface and pass it to `hydra.Config`:

```go
type MyStorage struct{ /* ... */ }

func (s *MyStorage) SaveJob(ctx context.Context, job *domain.Job) error { /* ... */ }
// ... implement every method of storage.Storage
var _ storage.Storage = (*MyStorage)(nil) // compile-time check

q := hydra.New(hydra.Config{Storage: &MyStorage{}})
```

## Broker scheduler mode

Hydra can also run as the scheduler of a message broker. `cmd/hydra-scheduler`
is a small binary with no HTTP or gRPC surface. You deploy it next to NATS
JetStream (Kafka is planned) and it only consumes and republishes:

1. A producer publishes an event whose **headers** carry a recurrence (a
   CloudEvent in binary mode with `recurrence*` extension attributes) on the
   subject of its occurrences under a prefix: `schedule.notification.adherence`
   schedules occurrences on `notification.adherence`.
2. The scheduler stores it as a schedule, the body byte for byte, without
   reading it: the data may be JSON, Protobuf, Avro or anything else, and
   occurrences carry the very same bytes.
3. On every occurrence it publishes the event on the subject **without the
   prefix**, with the same body and headers, a new `ce-id` and `ce-time`,
   `ce-hydra*` attributes and no `ce-recurrence*` ones.
4. Consumers consume that subject as usual: definitions never reach them.

Definitions belong in a stream of their own (`schedule.>`), ideally with
work-queue retention: hydra-scheduler is its only consumer and a definition is
removed once stored. The scheduler never reads back its own occurrences.

```bash
nats stream add SCHEDULES --subjects 'schedule.>' --retention work --dupe-window 2m --defaults
nats pub schedule.notification.adherence \
  -H ce-specversion:1.0 -H ce-id:evt-1 -H ce-source:/clinic -H ce-type:com.acme.adherence \
  -H ce-recurrenceid:adherence-p-001 -H ce-recurrencetype:cron \
  -H 'ce-recurrencerule:0 9 * * *' -H ce-recurrenceoffset:-PT5M \
  -H content-type:application/json '{"patient":"p-001"}'
```

For a plain overview, with diagrams, see
[docs/SCHEDULER.md](docs/SCHEDULER.md). The full contract, every attribute
and what happens to each message, is in [docs/CONTRACT.md](docs/CONTRACT.md). Package [`contract`](contract) implements
it for Go, and [examples/clients](examples/clients) shows producers and
consumers in Go, Rust and Node.js; in Go, the client
([examples/client](examples/client)) spares you the contract.

### Managing definitions

A `recurrenceid` (always required, chosen by the producer) has a lifecycle
driven by `recurrenceaction`. Changes go through the stream, so they are
ordered (by when the stream stored them) and traced; with the
[HTTP gateway](#http-gateway) they come over HTTP instead, through the same
path.

| Action             | Effect                                                                            | Repeated                                                                                                                                              |
| ------------------ | --------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `create` (default) | Stores the definition, revision 1                                                 | The same definition changes nothing. A different one under the id of a live schedule is rejected (`hydra_definitions_conflict_total`): send `replace` |
| `replace`          | Archives the current revision as `<subject>\|<id>#<n>` and starts revision n+1    | The same definition changes nothing                                                                                                                   |
| `pause`            | Stops firing                                                                      | No effect                                                                                                                                             |
| `resume`           | Continues from the next occurrence after now; those due while paused are skipped  | No effect                                                                                                                                             |
| `cancel`           | Stops for good, kept as history                                                   | No effect                                                                                                                                             |
| `delete`           | Removes the schedule, its body and its archived revisions, leaving a tombstone    | No effect                                                                                                                                             |
| `put`              | Replaces the data (the body) with the message's, keeping rule, progress and state | The same data changes nothing                                                                                                                         |
| `patch`            | Merges the message's JSON Merge Patch (RFC 7386) into the data                    | Already applied: nothing changes                                                                                                                      |
| `rollback`         | Restores the data of revision `recurrencerevision` (default the previous one)     | A new revision each time, unless the data is already that                                                                                             |

- **Idempotent.** Producers can retry freely: a definition is recognised by a
  fingerprint of its recurrence, type, source, content type and body, whatever
  event carries it. Once a schedule ended, or after a cancel or delete, a
  `create` starts a new revision.
- **Changes are revisions, not edits.** A replacement keeps the previous
  revision, with its progress, under its own id, and the new one records
  which it replaced. `hydra-scheduler schedule <subject> <id>` walks the chain
  back. Each revision stores the trace id of the change that made it (from
  `ce-traceparent`, or the event id), and pauses, resumes and cancellations
  record theirs too.
- **Occurrences say where they come from:** `ce-hydraschedule`,
  `ce-hydraoccurrence` (the nominal time, without offset or jitter),
  `ce-hydrarevision` and `ce-hydratrace`; `ce-traceparent` is inherited.
- **Data changes keep the rule.** `put`, `patch` and `rollback` make a new
  revision with other data and everything else as it was, and reject rule
  attributes. Occurrences published afterwards carry the new data (see
  [CONTRACT.md](docs/CONTRACT.md#changing-only-the-data)).
- **The data is opaque; the history is bounded.** Every body but a `patch`'s
  is stored and republished byte for byte, never read; `patch` is the one
  action that reads data, and it needs JSON on both sides. `HISTORY_REVISIONS`
  (default 3) keeps only the newest archived revisions of each schedule, next
  to `HISTORY_TTL`, so a schedule under constant change cannot grow history
  without bound. A `rollback` to a revision past the retention is discarded
  with a clear error.
- **Out of order is safe.** A change older than the stored one (by stream
  time) is ignored. A cancel or delete processed before the definition it
  targets leaves a tombstone that rejects it.
- **Groups.** `ce-recurrencegroup` puts a schedule in a group of its subject.
  A `pause`, `resume`, `cancel` or `delete` with `ce-recurrencegroup` and no
  `ce-recurrenceid` changes every schedule of the group; a group's `resume`
  leaves alone the schedules paused one by one. Occurrences carry
  `ce-hydragroup` (see [CONTRACT.md](docs/CONTRACT.md#groups)).

### HTTP gateway

The `-http` images (`hydra-scheduler:0.3.0-redis-http`, build tag `http`) can
take definitions over HTTP **instead of** from the broker. With `GATEWAY_ADDR`
set, that is the only way in: the scheduler creates no consumer, refuses
`SCHEDULE_SOURCES`, `SCHEDULE_GROUP`, `SCHEDULE_START_FROM` and
`NATS_SUBJECTS`, and uses the broker only to publish occurrences. Without it,
the `-http` image takes them from the broker like the others, and `GATEWAY_*`
settings are refused. The other images carry no gateway code and refuse
`GATEWAY_ADDR`.

Definitions come by REST
(`PUT /v1/queues/reminders/schedules/renewal-9`, `POST .../pause`, groups,
data) or as the very CloudEvents a producer publishes (`POST
/v1/queues/reminders/events`, binary, structured or batch). Each becomes the
definition it stands for and goes through the same path as one from the
stream, so validation, revisions and ordering are the same; the request is
answered once it is stored, with what it did or why it was rejected. The
scheduler publishes the occurrences on NATS as always.

The broker stays the more resilient way in: it keeps a definition while the
scheduler is down, where an HTTP request fails and must be retried (writes are
idempotent); run several instances on a shared store behind a load balancer.
Switching from the broker to HTTP, let the consumer drain first: definitions
left in the stream are not processed (see
[docs/GATEWAY.md](docs/GATEWAY.md#hydra-scheduler-from-the-broker-or-over-http)).

Requests authenticate as NATS clients do, with the same credentials
(`GATEWAY_AUTH_FILE`: users, tokens, NKeys, an operator for `.creds` users,
client certificates), and need publish permission on the definition subject,
`schedule.<queue>`, as on the broker. See [docs/GATEWAY.md](docs/GATEWAY.md).

```bash
docker run -p 9000:9000 -e BROKER_URL=nats://nats:4222 -e STORE=redis://valkey:6379/0 \
  -e GATEWAY_ADDR=:9000 -e GATEWAY_AUTH_FILE=/etc/hydra/auth.json \
  -v ./auth.json:/etc/hydra/auth.json:ro ghcr.io/zsweiter/hydra-scheduler:0.3.0-redis-http
```

### Delivery

hydra-scheduler stores nothing but the schedules. Due occurrences are
published in batches, with asynchronous JetStream publishes, and an occurrence
is claimed (its schedule advanced) only once JetStream acknowledged it. One
that failed is published again, with exponential backoff, and its schedule
waits: nothing is lost, and a schedule failing ten times in a row shows in
`hydra_schedules_stalled`.

Definitions are processed concurrently (in order per schedule) and stored in
batches: a message is acknowledged only after the batch holding it is
committed, so an acknowledged definition is never lost.

The occurrence id is deterministic and is sent as `Nats-Msg-Id`, so
JetStream drops a repeat inside the stream's deduplication window (two minutes
by default). A repeat happens when an occurrence is published but its claim
fails, for example while the store is unreachable; if that can last longer,
widen the stream's `duplicate_window`. Consumers should be idempotent anyway.

To run the demo, which starts NATS, the scheduler, a producer and a consumer
that logs occurrences:

```bash
docker compose -f examples/nats-scheduler/docker-compose.yml up --build
```

Several instances can run against the same Redis (Valkey, Dragonfly) or
PostgreSQL store and share the same durable consumers. They split the
schedules into shards (see [Scaling](#scaling)), each occurrence is claimed
once, and if an instance dies, the others take over its schedules. SQLite is
for a single instance.

### Configuration

Like the transports of a NestJS microservice, the configuration has two
layers. The settings below mean the same whatever the broker; each
transport's own settings carry its name as prefix (`NATS_*`). The scheme of
`BROKER_URL` picks the transport: only NATS (`nats://`, `tls://`, `ws://`,
`wss://`) exists today.

All environment variables are also documented in
`cmd/hydra-scheduler/main.go`. Durations are ISO 8601, like the contract's.

| Variable                             | Purpose                                                                                                                                                                                                       |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `BROKER_URL`                         | `<transport>://<server>[,<server>...]`: the scheme picks the transport and is written once (`nats://n1:4222,n2:4222`); default `nats://127.0.0.1:4222`                                                        |
| `SCHEDULE_SOURCES`                   | Where definitions are published, comma-separated: NATS streams (required, unless `GATEWAY_ADDR`)                                                                                                              |
| `SCHEDULE_PREFIX`                    | Marks an event as a definition: one on `<prefix><subject>` schedules occurrences on `<subject>` (default `schedule.`)                                                                                         |
| `SCHEDULE_GROUP`                     | Consumer group every instance shares, so each definition is processed once: the NATS durable consumer (default `hydra-scheduler`)                                                                             |
| `SCHEDULE_START_FROM`                | `new` or `all`: where a new group starts (default `new`)                                                                                                                                                      |
| `STORE`                              | `sqlite:hydra.db` (default of the sqlite build), `redis://host:6379/0`, `redis-cluster://host:7000?addr=host:7001` or `postgres://user:pass@host:5432/db`; redis URLs take `?prefix=`                         |
| `SYNC_INTERVAL`                      | How often instances sharing a store renew their membership and resync (default `PT5S` with Redis and PostgreSQL, off with SQLite)                                                                             |
| `HISTORY_TTL`                        | Delete ended, cancelled and archived schedules older than this (default `P7D`, `0` keeps them)                                                                                                                |
| `HISTORY_REVISIONS`                  | Archived revisions kept per schedule, newest first; older ones are deleted as new revisions are made (default `3`, `0` keeps them all)                                                                        |
| `MAX_DATA`                           | Largest definition body, in bytes; a bigger one is discarded (default `1048576`, the NATS `max_payload` default). Keep it at or under the broker's limit, so a stored body is always publishable back         |
| `CONSUMER_WORKERS`, `CONSUMER_BATCH` | Workers processing definitions at once, at most (in order per schedule; they start with the load and stop when idle), and definitions stored per write (default 16, 2 with SQLite, which has one writer; 256) |
| `FIRE_BATCH`, `CLAIM_CONCURRENCY`    | Due schedules fired together, and concurrent claim round trips per batch (default 512; 4, or 1 with SQLite)                                                                                                   |
| `CATCHUP_BATCH`                      | Occurrences a `catch_up` schedule replays per claim (default 100)                                                                                                                                             |
| `WINDOW`, `WINDOW_LIMIT`             | How far ahead, and how many, schedules are held in memory (default `PT1M`, 10000)                                                                                                                             |
| `SHUTDOWN_TIMEOUT`                   | How long definitions received and the batch being fired may still take once a shutdown starts (default `PT5S`; see [Graceful shutdown](#graceful-shutdown))                                                   |
| `ADMIN_ADDR`                         | Internal admin port for `/livez`, `/readyz`, `/healthz` and `/metrics` (off by default; `:8080` in the image, used by its `HEALTHCHECK`)                                                                      |
| `GATEWAY_ADDR`, `GATEWAY_*`          | `-http` images: take definitions over the [HTTP gateway](#http-gateway) instead of from the broker (off by default)                                                                                           |
| `PPROF_ADDR`                         | Go profiler (`/debug/pprof/`) on its own listener, e.g. `127.0.0.1:6060`, in builds with `EXTRA_TAGS=pprof` (off by default; keep it off public interfaces)                                                   |
| `LOG_FORMAT`, `LOG_LEVEL`            | `json` (default) or `text`; `debug` to `error`                                                                                                                                                                |

NATS JetStream:

| Variable                                       | Purpose                                                                                                                |
| ---------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `NATS_SUBJECTS`                                | Subject filters under the prefix, wildcards allowed; each stream is consumed through those in it (default `<prefix>>`) |
| `NATS_CREDS`, `NATS_NKEY_SEED`                 | Credentials file (JWT + NKey), or NKey seed file                                                                       |
| `NATS_USER`/`NATS_PASSWORD`, `NATS_TOKEN`      | User and password, or token                                                                                            |
| `NATS_TLS_CA`, `NATS_TLS_CERT`, `NATS_TLS_KEY` | TLS and mutual TLS                                                                                                     |

Logs: every change of a schedule (created, replaced, paused, data changed...)
is logged at `info`. A definition that breaks the contract, a rule that does
not parse or a zone conflict among them, is discarded and logged at `error`,
with `event: definition_invalid` and the `attribute` at fault. So is a stored
rule that no longer compiles (`event: rule_uncompilable`), once per revision.
The queue logs dead letters at `warn` and handler panics at `error`, with
their stack.

Renamed settings still work and log a warning; the new name wins when both
are set (a warning says the old one is ignored):

| Since 0.2.5           | 0.2.4            | 0.2.3                  |
| --------------------- | ---------------- | ---------------------- |
| `BROKER_URL`          | `NATS_URL`       | `NATS_URL`             |
| `SCHEDULE_SOURCES`    | `STREAMS`        | `HYDRA_STREAMS`        |
| `SCHEDULE_PREFIX`     | `SUBJECT_PREFIX` | `HYDRA_SUBJECT_PREFIX` |
| `SCHEDULE_GROUP`      | `CONSUMER`       | `HYDRA_CONSUMER`       |
| `SCHEDULE_START_FROM` | `DELIVER`        | `HYDRA_DELIVER`        |
| `NATS_SUBJECTS`       | `SUBJECTS`       | `HYDRA_SUBJECTS`       |
| `ADMIN_ADDR`          | `ADMIN_ADDR`     | `HYDRA_HTTP_ADDR`      |
| any other `X`         | `X`              | `HYDRA_X`              |

### Metrics

`/metrics` exposes only what hydra knows and an operator acts on; each answers
an alert or a sizing question. Broker-side figures (consumer lag,
redeliveries, stream rates) come from NATS monitoring (`/jsz`,
`prometheus-nats-exporter`), and CPU and memory from the container platform,
so they are not repeated. No metric is labelled by subject or schedule: that
cardinality grows with the producers.

| Metric                                                                             | Why                                                                                                                                                                                                                                               |
| ---------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `hydra_definitions_total{result}`                                                  | What producers send and what came of it: `registered`, `replaced`, `duplicate`, `paused`, `resumed`, `cancelled`, `deleted`, `data_changed`, `stale`, `conflict`, `unknown`, `invalid`. Alert on the last three: a producer breaking the contract |
| `hydra_messages_ignored_total`                                                     | Messages without recurrence under the prefix: someone publishes something else there                                                                                                                                                              |
| `hydra_occurrences_published_total`, `hydra_publish_errors_total`                  | Throughput, and occurrences JetStream refused (retried)                                                                                                                                                                                           |
| `hydra_publish_delay_seconds` (histogram)                                          | How late occurrences are published: the scheduler's SLO. Its p99 shows an overloaded instance or store before anything fails                                                                                                                      |
| `hydra_deliveries_retried_total`, `hydra_schedules_stalled`                        | Delivery retries, and schedules failing ten times in a row (alert)                                                                                                                                                                                |
| `hydra_store_errors_total{component}`                                              | Store operations that failed and are retried, while consuming definitions or while scheduling (alert)                                                                                                                                             |
| `hydra_occurrences_claimed_total`, `hydra_claims_lost_total`                       | Occurrences fired by this instance; lost claims grow while instances rebalance                                                                                                                                                                    |
| `hydra_schedules_loaded`, `hydra_catchup_backlog`, `hydra_shards_owned`            | Memory held, misfires still replaying, share of the cluster                                                                                                                                                                                       |
| `hydra_group_changes_total`, `hydra_group_members_changed_total`                   | Changes of whole groups, and the schedules they changed                                                                                                                                                                                           |
| `hydra_gateway_requests_total{route,code}`, `hydra_gateway_request_seconds{route}` | The HTTP gateway, when on: requests by route and status, and how long they take                                                                                                                                                                   |
| `hydra_history_purged_total`                                                       | Records `HISTORY_TTL` or `HISTORY_REVISIONS` deleted                                                                                                                                                                                              |
| `hydra_nats_connected`, `hydra_nats_reconnects_total`                              | Connection up, and how often it flaps                                                                                                                                                                                                             |
| `hydra_streams_down`, `hydra_consumer_restarts_total`                              | Streams not being consumed (alert), and consumers recreated after being lost                                                                                                                                                                      |
| `hydra_consumer_workers`                                                           | Consumer workers running: idle at 0, at `CONSUMER_WORKERS` under sustained load                                                                                                                                                                   |
| `hydra_group_barrier_waits_total`, `hydra_group_barrier_timeouts_total`            | Group changes that waited for the definitions published before them, and those applied first after 10 s (alert: a definition failing over and over)                                                                                               |
| `hydra_build_info{version}`                                                        | Which version runs where, during a rollout                                                                                                                                                                                                        |

### Logs

Logs are structured (`slog`, JSON by default) and every entry carries a
`component`. At the default level, `info`, an instance logs only its start,
shard rebalances, history purges, NATS reconnections and recoveries; failures
are logged once per batch, not per message, so an outage does not flood them.

| Level   | What                                                                                                                                                                                                                |
| ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `error` | The store failed (loading, claiming, syncing, storing definitions, purging); the operation is retried                                                                                                               |
| `warn`  | A definition was discarded (invalid, conflict, unknown schedule), publishes failed, a schedule stalled, a stored rule no longer compiles, NATS disconnected, a consumer was lost (deleted, or its stream recreated) |
| `info`  | Started, schedules loaded, consuming a stream, shards rebalanced, history purged, delivery recovered, NATS reconnected                                                                                              |
| `debug` | Each definition applied or ignored, stale changes, redeliveries, each delivery retry                                                                                                                                |

### Images and binaries

There are two binaries and two images per store. Each carries only its own
store's code, and the `-http` one also the [HTTP gateway](#http-gateway)
(about 0.7 MB more):

| Store                    | Image                                             | Binary (amd64)                              |
| ------------------------ | ------------------------------------------------- | ------------------------------------------- |
| SQLite, single instance  | `ghcr.io/zsweiter/hydra-scheduler:0.3.0-sqlite`   | 11.6 MB, CGO linked statically against musl |
| Redis, Valkey, Dragonfly | `ghcr.io/zsweiter/hydra-scheduler:0.3.0-redis`    | 10.9 MB, pure Go                            |
| PostgreSQL               | `ghcr.io/zsweiter/hydra-scheduler:0.3.0-postgres` | 13.7 MB, pure Go                            |

Add `-http` for the gateway: `hydra-scheduler:0.3.0-redis-http`.

Images are multi-arch (`linux/amd64`, `linux/arm64`) and built `FROM scratch`:
the static binary, CA certificates and nothing else. Their health check is the
binary itself (`hydra-scheduler probe -healthy`). They run as an unprivileged user
with `/data` as working directory, so the SQLite image keeps its database in
`/data/hydra.db` (mount a volume there).
The `:sqlite`, `:redis` and `:postgres` tags (and their `-http`) follow the
latest release.

```bash
docker run -e BROKER_URL=nats://nats:4222 -e SCHEDULE_SOURCES=SCHEDULES \
  -e STORE=redis://valkey:6379/0 ghcr.io/zsweiter/hydra-scheduler:redis
```

Pushing a `v*` tag runs `.github/workflows/release.yml`:

1. It runs the unit tests, then the integration tests against Valkey,
   Dragonfly, PostgreSQL and NATS.
2. It pushes the six images to the GitHub Container Registry.
3. It attaches `hydra-scheduler-<store>[-http]-<version>-linux-<arch>.tar.gz` and
   `SHA256SUMS` to the GitHub release.

The first push creates the package as private. Make it public once in its
settings on GitHub.

### Running with systemd

The release binaries are static and need nothing installed. `deploy/systemd/`
has a unit and its environment file:

```bash
install -m 0755 hydra-scheduler-sqlite /usr/local/bin/hydra-scheduler
install -m 0644 deploy/systemd/hydra-scheduler.service /etc/systemd/system/
install -m 0640 deploy/systemd/hydra-scheduler.env /etc/hydra-scheduler.env   # then edit it
systemctl daemon-reload && systemctl enable --now hydra-scheduler
journalctl -u hydra-scheduler -f
```

The unit:

- is `Type=notify`: hydra-scheduler reports ready once the store is open,
  NATS connected and the schedules loaded, so units ordered after it start
  then. A failed start shows in `systemctl status`.
- keeps the SQLite database in its state directory,
  `/var/lib/hydra-scheduler/hydra.db`. The binary reads `STATE_DIRECTORY`.
- sets `MemoryMax=512M`. hydra-scheduler reads the limit of its own cgroup
  and sets the Go runtime's soft limit to 90% of it.
- runs as a dynamic user with a read-only system, no devices, no
  capabilities and a syscall filter. It only needs the network and its
  state directory.
- puts the probes and `/metrics` on `127.0.0.1:8080` and logs in
  text format (journald adds the time).

For several instances on one host, copy the unit as `hydra-scheduler@.service`
with `EnvironmentFile=/etc/hydra-scheduler-%i.env`.

### Building

Both architectures are cross-compiled with Docker, so arm64 (aarch64) builds
at native speed on amd64 and no local cross toolchain is needed:

```bash
make scheduler                 # bin/hydra-scheduler-{sqlite,redis,postgres}[-http] for this machine
make scheduler-redis-http      # just one (sqlite needs a C compiler)
make scheduler-binaries        # bin/linux_{amd64,arm64}/hydra-scheduler-<store>[-http]
make scheduler-images          # hydra-scheduler:0.3.0-<store>[-http] and :<store>[-http], multi-arch
make scheduler-images PUSH=1 IMAGE=registry.example.com/hydra-scheduler
make scheduler-images STORES=redis PLATFORMS=linux/arm64
```

`VERSION`, `IMAGE`, `STORES`, `PLATFORMS` and `EXTRA_TAGS` can be overridden.
`EXTRA_TAGS=pprof` builds the profiler in (`PPROF_ADDR`); release builds
leave it out, which saves about 600 KB. The store is
picked with a build tag (`go build -tags redis ./cmd/hydra-scheduler`); a build
without one includes all three. The `http` tag adds the gateway. `hydra-scheduler version` prints the version
built in. Loading a multi-arch image locally needs Docker's containerd image
store; without it, push to a registry with `PUSH=1`.

### Operating it

The admin subcommands read the same store and print JSON lines. They can run
next to a live scheduler, for example with
`docker run --rm --env-file … hydra-scheduler …`:

```bash
hydra-scheduler schedules --status active
hydra-scheduler schedules --status finished --status cancelled   # history
hydra-scheduler schedule notification.billing sub-9              # current revision, then the archived ones
hydra-scheduler group reminders tenant-7                          # counts by status, then the members
hydra-scheduler schedules --group reminders tenant-7 --status paused
```

The admin commands only read. To change a schedule, publish to its stream:

```bash
nats pub notification.billing -H ce-specversion:1.0 -H ce-id:ops-12 -H ce-source:/ops \
  -H ce-type:com.acme.ops -H ce-recurrenceid:sub-9 -H ce-recurrenceaction:pause \
  -H ce-traceparent:00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01 ''
```

Ended, cancelled and archived schedules are kept as history until
`HISTORY_TTL`. They are indexed apart, so they do not slow down
scheduling.

With a memory limit on its cgroup (a container's, or `MemoryMax=` on a systemd
unit or its slice), hydra-scheduler sets the Go runtime's soft limit to 90% of
it, unless `GOMEMLIMIT` is set. The GC then runs less often while memory is
plentiful, and harder only near the limit. Go already sizes `GOMAXPROCS` to the
CPU limit.

`hydra-scheduler probe` checks a running scheduler on `ADMIN_ADDR` (or the
`host:port` given after the check). Each exits 0 when it passes, or 1 with the reason. Use them
in scripts, container health checks or Kubernetes exec probes:

| Command                          | Endpoint   | Passes when                                                      |
| -------------------------------- | ---------- | ---------------------------------------------------------------- |
| `hydra-scheduler probe -live`    | `/livez`   | the process answers (Kubernetes liveness)                        |
| `hydra-scheduler probe -ready`   | `/readyz`  | NATS is connected, every stream consumed and the store reachable |
| `hydra-scheduler probe -healthy` | `/healthz` | it is ready and no schedule's delivery has stalled               |

Use `probe -live` for liveness: `-ready` and `-healthy` fail while NATS or the store
is down, and restarting does not fix that.

### Running several schedulers

hydra-scheduler scales out: start more replicas with the same `STORE` (Redis,
Valkey, Dragonfly or PostgreSQL; SQLite is for a single instance) and the
same `SCHEDULE_GROUP`.

- **Definitions** are split by the broker: the replicas share one consumer
  group (for NATS, one durable consumer), so each definition is stored by
  one of them.
- **Occurrences** are split by hydra: every schedule belongs to one of 256
  shards, and the live replicas, which renew a heartbeat in the store every
  `SYNC_INTERVAL`, divide the shards by rendezvous hashing. Each loads and
  fires only its own, so replicas spread both the load and the memory.
- **Joining or leaving** moves only the shards of that replica (about 1/n).
  One that stops cleanly hands them over at once; one that crashes, once its
  heartbeat expires (three intervals, 15 s by default).
- **No duplicates while shards move**: two replicas may own a shard for a
  moment, but each occurrence is claimed with an atomic compare-and-swap in
  the store, so only one publishes it.

### Graceful shutdown

On `SIGTERM` (or `SIGINT`), hydra-scheduler:

1. tells systemd it is stopping and takes no new definition, nor fires a new
   batch;
2. finishes, within `SHUTDOWN_TIMEOUT` (5 s by default), the definitions it
   already received (stored and acknowledged) and the batch it is firing
   (published and claimed);
3. leaves the cluster, so the other replicas take its shards on their next
   sync instead of after the heartbeat expires;
4. flushes the broker's acknowledgements, disconnects and closes the store.

Work still unfinished past `SHUTDOWN_TIMEOUT` is not lost: definitions are
redelivered by the broker, and occurrences fired again by whoever owns their
shard. They may then go out twice, as after a crash: delivery is at least
once. Leave the platform room for the whole sequence, about
`SHUTDOWN_TIMEOUT` plus 4 s: Docker waits 10 s by default
(`stop_grace_period`), Kubernetes 30 s (`terminationGracePeriodSeconds`) and
the systemd unit sets `TimeoutStopSec=30s`.

## Architecture

Hydra runs three independent subsystems:

```
┌──────────┐
│  Queue   │  ← public entry point (facade)
└────┬─────┘
     │
┌────▼─────┐  ┌──────────┐  ┌──────────────┐
│ Scheduler│  │Dispatcher│  │  Worker Pool │
│ (idle)   │  │ (idle)   │  │  (elastic)   │
│  ↓       │  │  ↓       │  │   ↓          │
│ heap     │  │ storage  │  │ goroutines   │
│ timer    │  │ batch    │  │ handlers     │
└──────────┘  └──────────┘  └──────────────┘
```

- **Scheduler**: transforms schedules into jobs, firing due ones in batches. Between occurrences it sleeps, waking only to extend its time window (every 30s by default).
- **Dispatcher**: claims jobs from storage and feeds the worker pool. Idle when no jobs exist.
- **Worker Pool**: executes job handlers. Scales up/down via signal (no polling).
- **All actors**: parked on channel selects when idle — zero CPU consumption.

## Stats

```go
stats, _ := q.Stats(ctx)
fmt.Printf("Pending: %d, Scheduled: %d, DLQ: %d, Workers: %d\n",
    stats.ReadyCount["emails"],
    stats.ScheduledCount,
    stats.DLQCount,
    stats.ActiveWorkers,
)
// Scheduler state of this instance
fmt.Println(stats.SchedulesLoaded, stats.CatchUpBacklog, stats.OwnedShards)
fmt.Println(stats.OccurrencesClaimed, stats.ClaimsLost, stats.OccurrencesDelivered, stats.OccurrencesOutboxed)
// Completed jobs whose acknowledgement failed: they run again (alert above 0)
fmt.Println(stats.AcksFailed)
```

## License

MIT
