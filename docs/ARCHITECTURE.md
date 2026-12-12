# Hydra Architecture

## Overview

Hydra is a persistent job processing system built around three independent runtime subsystems:

1. **Storage** — the source of truth.
2. **Scheduler** — transforms recurring schedules into executable jobs.
3. **Worker Pool** — executes jobs.

The Queue API acts as the single public entry point and coordinates all interactions between these components.

Both the Scheduler and Worker Pool are designed as **idle-first actors**. They remain dormant when no work exists and are activated through lightweight signals whenever new work arrives.

# Core Components

## Queue

The Queue acts as a facade.

Responsibilities:

- Accept jobs.
- Accept recurring schedules.
- Register workers.
- Control queue lifecycle.
- Expose metrics and statistics.

The Queue never executes jobs directly.

---

## Storage

Storage is the system of record.

Responsibilities:

- Persist jobs.
- Persist schedules.
- Persist execution state.
- Persist leases.
- Support crash recovery.

Implementations:

- Memory (default when no storage is configured; for tests only, nothing survives a restart)
- SQLite (single instance)
- Redis, Valkey, Dragonfly (single instance or several instances sharing it; Lua scripts declare every key they touch, as Dragonfly requires)
- PostgreSQL (single instance or several sharing it; `FOR UPDATE SKIP LOCKED` job claims)

`cmd/hydra-scheduler` compiles in one store per build tag
(`sqlite`, `redis`, `postgres`), so each released binary and
image carries a single store.

Finished and cancelled schedules, and completed jobs, are kept
as history. Each implementation indexes by status so that the
hot paths (loading active schedules, claiming ready jobs,
finding expired leases) never scan the history.

All runtime state can be reconstructed from storage.

---

## Scheduler

The Scheduler transforms schedules into executable jobs.

Responsibilities:

- Track upcoming schedule occurrences.
- Generate jobs.
- Update schedule state.
- Reinsert recurring schedules.

The Scheduler never executes jobs.

The Scheduler never holds full schedule objects in memory, and
holds entries only for the schedules due within its time window
(`ScheduleWindow`), among the shards its instance owns.

---

## Dispatcher

The Dispatcher bridges storage and workers.

Responsibilities:

- Claim jobs.
- Acquire leases.
- Batch loading.
- Recover expired leases.
- Feed jobs into worker pools.

The Dispatcher is responsible for ownership and locking.

---

## Worker Pool

The Worker Pool executes jobs.

Responsibilities:

- Receive claimed jobs.
- Execute handlers.
- ACK completed jobs.
- NACK failed jobs.
- Scale worker count.

The Worker Pool never performs scheduling.

---

# Public API

```go
type Producer interface {
	Submit(
		ctx context.Context,
		queue QueueName,
		job Job,
	) error

	RemoveJob(
		ctx context.Context,
		queue QueueName,
		jobID string,
	) error

	UpsertSchedule(
		ctx context.Context,
		queue QueueName,
		schedule Schedule,
	) error

	CancelSchedule(
		ctx context.Context,
		queue QueueName,
		scheduleID string,
	) error

	RemoveSchedule(
		ctx context.Context,
		queue QueueName,
		scheduleID string,
	) error

	PauseSchedule(
		ctx context.Context,
		queue QueueName,
		scheduleID string,
	) error

	ResumeSchedule(
		ctx context.Context,
		queue QueueName,
		scheduleID string,
	) error
}

type Consumer interface {
	Handle(queue QueueName, worker Worker)
}

type Queue interface {
	Producer
	Consumer

	Start(ctx context.Context) error
	Stop(ctx context.Context) error

	Pause(ctx context.Context, queue QueueName) error
	Resume(ctx context.Context, queue QueueName) error

	Stats(ctx context.Context) (StatsSnapshot, error)

	Inspector
}

// Inspector works without Start, e.g. from an admin command.
type Inspector interface {
	GetSchedule(ctx context.Context, scheduleID string) (*JobSchedule, error)
	ListSchedules(ctx context.Context, query ScheduleQuery) ([]*JobSchedule, error) // includes history
	ListJobs(ctx context.Context, query JobQuery) ([]*Job, error)                  // a schedule's occurrences
	ListDLQ(ctx context.Context, queue QueueName) ([]DeadLetter, error)
	RequeueDLQ(ctx context.Context, jobID string) error
}
```

---

# High-Level Architecture

```mermaid
flowchart TB

    App[Application]

    Queue[Queue API]

    Storage[(Storage)]

    Scheduler[Scheduler Engine]

    Heap[Schedule Heap]

    Dispatcher[Dispatcher]

    WorkerPool[Elastic Worker Pool]

    Registry[Worker Registry]

    Workers[Worker Instances]

    App --> Queue

    Queue --> Storage

    Queue --> Scheduler

    Scheduler --> Heap

    Heap --> Scheduler

    Scheduler --> Storage

    Scheduler --> Dispatcher

    Dispatcher --> Storage

    Dispatcher --> WorkerPool

    Registry --> WorkerPool

    WorkerPool --> Workers

    Workers --> Storage
```

---

# Job Lifecycle

Direct jobs bypass the scheduler entirely.

```mermaid
sequenceDiagram

    participant App
    participant Queue
    participant Storage
    participant Dispatcher
    participant WorkerPool
    participant Worker

    App->>Queue: Submit(Job)

    Queue->>Storage: Persist Job

    Queue->>Dispatcher: Signal()

    Dispatcher->>Storage: Claim Batch

    Storage-->>Dispatcher: Jobs

    Dispatcher->>WorkerPool: Dispatch

    WorkerPool->>Worker: Execute

    Worker->>Storage: ACK / NACK
```

---

# Schedule Lifecycle

Schedules are persistent entities.

An upsert operation either creates or updates a schedule definition.

```mermaid
sequenceDiagram

    participant App
    participant Queue
    participant Storage
    participant Scheduler

    App->>Queue: UpsertSchedule()

    Queue->>Storage: Persist Schedule

    Queue->>Scheduler: Notify(schedule as saved)

    Scheduler->>Scheduler: Compile Rule (cached)

    Scheduler->>Scheduler: Insert Heap Entry, if due within the window

    Scheduler->>Scheduler: Sleep
```

The event carries the schedule as saved (its timing, not its
payload), so taking it in costs no storage round trip; a burst
of saves is applied at once, keeping only the last change of
each schedule, and those due after the window are not even
compiled. Events without the schedule are loaded in batches.
The occurrence is checked against storage when it fires, so an
event overtaken by another change is corrected then.

---

# Schedule Execution Lifecycle

Due schedules fire in batches (up to `FireBatch`):

```mermaid
sequenceDiagram

    participant Heap
    participant Scheduler
    participant Direct as DirectWorker
    participant Storage
    participant Dispatcher

    Heap->>Scheduler: Due entries (a batch)

    Scheduler->>Storage: LoadSchedules(ids) — payloads, current state
    Scheduler->>Scheduler: Drop removed or moved ones, apply MisfirePolicy, build jobs

    opt queue delivered directly
        Scheduler->>Direct: jobs of the batch
        Direct-->>Scheduler: one error per job
    end

    Scheduler->>Storage: ClaimOccurrences(claims) — ClaimConcurrency round trips

    alt claimed
        Storage-->>Scheduler: NextRunAt moved, undelivered jobs persisted (atomic per claim)
        Scheduler->>Heap: Reinsert Next Occurrence
        Scheduler->>Dispatcher: Signal() if jobs were stored
    else another instance claimed it
        Storage-->>Scheduler: false
        Scheduler->>Storage: LoadSchedules(lost)
        Scheduler->>Heap: Reinsert from persisted state
    else storage error
        Scheduler->>Heap: Retry the same claim in 1s, without delivering again
    end
```

Each claim is a compare-and-swap on the schedule's persisted
`NextRunAt`: it only succeeds while the schedule is active and
`NextRunAt` still holds the occurrence being fired. Because its
jobs are written in the same operation, an occurrence is
generated exactly once even with several instances, and a crash
cannot lose it between "advance" and "persist". Batching only
saves round trips: claims succeed or fail one by one.

An occurrence delivered directly is claimed with no job: the
claim counts it (`Generated`) towards `MaxJobs`. If the claim
then fails to be written, the scheduler retries that same claim
without delivering again; if the process dies first, the
occurrence is delivered again when it fires on restart, which
is why direct delivery must be idempotent.

---

# Schedule Update Flow

Updating an existing schedule rebuilds its runtime representation.

```mermaid
sequenceDiagram

    participant App
    participant Queue
    participant Storage
    participant Scheduler
    participant Heap

    App->>Queue: UpsertSchedule()

    Queue->>Storage: Update Schedule

    Queue->>Scheduler: Signal()

    Scheduler->>Heap: Remove Old Entry

    Scheduler->>Storage: Load Updated Schedule

    Scheduler->>Heap: Insert New Entry
```

---

# Schedule Removal Flow

Removing a schedule stops future job generation. The record
is kept with status `cancelled`, as history and as a
tombstone (see Versioned upserts).

Already-created jobs remain unaffected.

```mermaid
sequenceDiagram

    participant App
    participant Queue
    participant Storage
    participant Scheduler
    participant Heap

    App->>Queue: CancelSchedule()

    Queue->>Storage: Status = Cancelled

    Queue->>Scheduler: Signal()

    Scheduler->>Heap: Remove Entry

    Scheduler-->>Queue: Complete
```

---

# Schedule Pause Flow

Paused schedules remain persisted but stop generating jobs.

```mermaid
sequenceDiagram

    participant App
    participant Queue
    participant Storage
    participant Scheduler

    App->>Queue: PauseSchedule()

    Queue->>Storage: Status = Paused

    Queue->>Scheduler: Signal()

    Scheduler->>Scheduler: Ignore Future Occurrences
```

---

# Schedule Resume Flow

Resuming a schedule recalculates its next occurrence.

```mermaid
sequenceDiagram

    participant App
    participant Queue
    participant Storage
    participant Scheduler
    participant Heap

    App->>Queue: ResumeSchedule()

    Queue->>Storage: Status = Active

    Queue->>Scheduler: Signal()

    Scheduler->>Storage: Load Schedule

    Scheduler->>Scheduler: Compute Next Occurrence

    Scheduler->>Heap: Reinsert Entry
```

---

# Queue Pause Flow

Queue pause affects job execution only. The paused set is
persisted, so every instance sharing the storage honours it.

Schedules may continue advancing internally, depending on policy.

```mermaid
stateDiagram-v2

    [*] --> Active

    Active --> Paused : Pause(queue)

    Paused --> Active : Resume(queue)
```

During pause:

```text
Scheduler        -> Active
Storage          -> Active
Dispatcher       -> Stopped
Worker Pool      -> Stopped
```

No jobs are executed.

---

# Scheduler Internal Model

The scheduler stores only the minimum information necessary for
ordering, without the payload (about 320 bytes per schedule,
compiled rule included; time zones are shared):

```go
type HeapEntry struct {
	ScheduleID    string
	JobName       string
	Queue         QueueName
	Priority      int
	MisfirePolicy domain.MisfirePolicy

	NextRunNanos int64 // when to fire
	ClaimNanos   int64 // persisted NextRunAt the claim expects

	MaxJobs, GeneratedJobs int
	UpdatedAt time.Time   // revision the entry was built from
	compiled  CompiledSchedule
	pending   *storage.Claim // a claim whose write failed, retried as is
}
```

The heap is not a cache of schedules: it holds only what
orders them. Two small caches sit next to it:

- **Compiled rules** (cron and RRULE), shared by the queue API,
  the broker bridge and the scheduler, so a definition is
  compiled once rather than when it is validated, prepared and
  taken in. An RRULE re-anchors itself at a recent period, so
  its next occurrence costs the same whether it started
  yesterday or years ago (rrule-go alone walks every occurrence
  since DTSTART).
- **Payloads of recent revisions** (`Data`, `Metadata`), keyed
  by schedule, `UpdatedAt` and `Version`, for stores that can
  load schedules without them (`storage.LightScheduleLoader`).
  A schedule firing often is then checked against storage
  without reading and decoding its payload again. Saves by this
  instance drop their entry; a save elsewhere changes
  `UpdatedAt` (and, from the bridge, `Version`), so it is read
  in full again.

The heap itself

It is merely a temporal execution index of a window of time:

```mermaid
flowchart LR

    Storage[(due index:\nactive, next_run_at, shard)] -->|LoadDueSchedules\nhorizon .. now+window| Heap

    Heap[ScheduleHeap\nby time] -->|due| Batch

    Backlog[BacklogHeap\nby priority, then time] -->|slices| Batch

    Batch -->|LoadSchedules\nClaimOccurrences| Storage

    Batch -->|still behind| Backlog

    Batch -->|next within window| Heap
```

- Every half window the window is extended: only schedules due
  between the old horizon and now+window are loaded. Every 20
  extensions, after a load truncated at `ScheduleWindowLimit`
  (once the heap drains), or when the owned shards change, it is
  reloaded in full. A next occurrence past the window is dropped
  from memory and comes back with a later load.
- An entry is checked against the stored schedule when it
  fires: a schedule removed, paused or claimed elsewhere does not
  fire, and one changed since it was loaded is recompiled.
- A catch-up schedule generates at most `CatchUpBatch` jobs per
  claim. If it is still behind, the claim persists the first
  occurrence not yet generated as `NextRunAt`, and the entry
  moves to the backlog. Due entries go first, and the backlog
  gets slices after every few of them (`backlogEvery`), so
  replaying a backlog delays on-time occurrences by at most one
  batch, and on-time load cannot starve a backlog. A batch takes
  backlog slices of one priority only, so a less important
  backlog waits for the more important ones.

The heap stays a binary heap: popping and pushing an entry
costs a few µs with a million entries, and storage round trips,
not the heap, bound throughput (see `make loadtest` and
`make e2e` for figures on a given machine).

---

# Scheduler State Machine

```mermaid
stateDiagram-v2

    [*] --> Idle

    Idle --> Active : New Schedule

    Active --> Processing : Schedule Due

    Processing --> Active

    Active --> Idle : Heap Empty
```

---

# Worker Registration

Workers are registered by queue.

```mermaid
flowchart LR

    EmailQueue[emails]
    ReportQueue[reports]
    NotificationQueue[notifications]

    Registry[Worker Registry]

    EmailQueue --> Registry
    ReportQueue --> Registry
    NotificationQueue --> Registry
```

Example:

```go
queue.Handle("emails", EmailWorker{})
queue.Handle("reports", ReportWorker{})
```

---

# Elastic Worker Pool

Workers are dynamically created and destroyed according to workload.

```mermaid
flowchart TD

    Backlog[Queue Backlog]

    Evaluate[Evaluate Load]

    ScaleUp[Spawn Workers]

    ScaleDown[Destroy Workers]

    Backlog --> Evaluate

    Evaluate --> ScaleUp

    Evaluate --> ScaleDown
```

Inputs used for scaling:

- Pending jobs
- Processing jobs
- Queue backlog
- Average processing latency
- Throughput

---

# Worker Pool State Machine

```mermaid
stateDiagram-v2

    [*] --> Idle

    Idle --> Claiming : Signal

    Claiming --> Processing

    Processing --> ScaleUp

    ScaleUp --> Processing

    Processing --> ScaleDown

    ScaleDown --> Processing

    Processing --> Idle : No Work
```

---

# Job Claiming

Workers never claim jobs directly.

The Dispatcher owns job acquisition.

```mermaid
sequenceDiagram

    participant Dispatcher
    participant Storage
    participant WorkerPool

    Dispatcher->>Storage: Claim(100)

    Storage-->>Dispatcher: Claimed Jobs

    Dispatcher->>WorkerPool: Dispatch
```

Batch claiming dramatically reduces storage round trips.

---

# Job Leasing

A lease grants temporary ownership.

```mermaid
stateDiagram-v2

    [*] --> Pending

    Pending --> Processing : Claim

    Processing --> Completed : ACK

    Processing --> Pending : NACK

    Processing --> Pending : Lease Expired
```

Example:

```go
type Lease struct {
	WorkerID string
	ExpiresAt time.Time
}
```

---

# Recovery Flow

Recovery runs at startup and, when `SyncInterval` is set,
periodically (see Running several instances).

```mermaid
flowchart TB

    Start

    LoadSchedules[Load Active Schedules]

    BuildHeap[Build Schedule Heap]

    RecoverJobs[Recover Expired Leases]

    SignalDispatcher[Wake Dispatcher]

    Ready[System Ready]

    Start --> LoadSchedules

    LoadSchedules --> BuildHeap

    BuildHeap --> RecoverJobs

    RecoverJobs --> SignalDispatcher

    SignalDispatcher --> Ready
```

---

# Idle-First Runtime Model

The entire system is designed around sleeping actors.

```mermaid
flowchart LR

    NewWork[New Work]

    Signal[Signal]

    Wake[Wake Actor]

    Process[Process]

    Sleep[Return To Idle]

    NewWork --> Signal

    Signal --> Wake

    Wake --> Process

    Process --> Sleep
```

This applies equally to:

- Scheduler
- Dispatcher
- Worker Pool

When no jobs or schedules are due, hydra consumes effectively zero scheduling CPU. The only storage query it makes is extending the scheduler's time window, one indexed query every half window (30s by default). That load is what keeps memory bounded when there are many schedules.

# Edge Cases

## Worker Crash

Scenario:

```text
Job claimed
Worker crashes
```

Expected behavior:

- Job becomes claimable again
- Retry policy is respected

---

## Long Running Jobs

Scenario:

```text
Job execution exceeds normal duration
```

Expected behavior:

- Lease remains valid: while a handler runs, its lease is
  extended every `LeaseTTL/3`
- Job is not duplicated

---

## Scheduler Downtime

Scenario:

```text
Scheduler offline
```

Expected behavior:

- Missed schedules are handled according to MisfirePolicy.
  The next occurrence is persisted, so on restart the
  scheduler resumes from it instead of from "now".
- CatchUp replays in ordered batches, time sliced with on-time
  occurrences and ordered by Priority across schedules (see
  Scheduler Internal Model). Its position is persisted after
  every batch.

Policies:

- Skip
- RunOnce
- CatchUp

---

## Retry Overflow

Scenario:

```text
Exponential backoff grows indefinitely
```

Expected behavior:

- Delay is capped

---

## Dead Letter

Scenario:

```text
Max attempts exceeded
```

Expected behavior:

- Job moves to dead letter state

---

# Versioned upserts

A schedule may carry a `Version` (for the broker bridge, when
the stream stored the message that defined it, in nanoseconds:
unlike the sequence, it keeps growing when a stream is
recreated). When non-zero,
saving a schedule whose version is not greater than the stored
one fails with `ErrStaleVersion` and changes nothing.

Cancellations are versioned tombstones (status `cancelled`),
not deletions. Together this makes the outcome independent of
processing order: a cancellation processed before its
definition, or an old update processed after a newer one, is
rejected instead of reviving or overwriting the schedule.

Re-upserting an unchanged rule keeps the schedule's progress
(`GeneratedJobs`, `NextRunAt`), so a redelivered definition
does not restart it.

The broker bridge builds a lifecycle on top (see Broker
scheduler mode): creates are idempotent by fingerprint, a
replacement archives the current revision under
`<id>#<revision>` (status `archived`) before writing the new
one, and every revision and state change records a trace id.

---

# Running several instances

Several instances may share a Redis (Valkey, Dragonfly) or
PostgreSQL storage.

- Each occurrence is claimed atomically (`ClaimOccurrences`).
- Jobs are claimed with leases; a crashed instance's leases
  expire and are recovered by the others.
- With `SyncInterval > 0`, every instance periodically loads
  the schedules of its window changed elsewhere since its last
  sync (`DueQuery.ChangedSince`), recovers expired leases,
  refreshes paused queues and wakes its dispatcher for jobs
  submitted by others. Correctness does not depend on it; it
  only bounds how long an instance takes to notice that work.

With `SyncInterval = 0` (the default), hydra stays fully
idle-first and assumes a single instance.

Instances split the schedules into 256 shards
(`domain.ScheduleShard`, a stable hash of the id):

- Every sync, an instance renews its heartbeat
  (`Storage.Heartbeat`) and receives the live members. Each
  shard belongs to the member with the highest rendezvous hash
  for it (`domain.OwnedShards`), so a join or leave moves only
  the shards that member gains or loses, about 1/n.
- A clean stop leaves the membership at once. A crash is
  noticed when the heartbeat expires (3 × `SyncInterval`).
- During a membership change, two instances may briefly own a
  shard, or none may. Overlap is harmless because claims are
  atomic. A shard owned by none is taken at the next sync, and
  the misfire policy covers the delay.
- A schedule registered on a non-owner instance fires there
  once, then its owner takes over. A new schedule therefore
  never waits for the owner's next sync.

---

# Broker scheduler mode

`cmd/hydra-scheduler` makes hydra the scheduler of a message
broker (NATS JetStream for now); [SCHEDULER.md](SCHEDULER.md)
explains it without the internals. It is built from the
scheduler alone (package `scheduling`), the `bridge` and a
transport adapter: no job queue, worker pool or dead letters,
and only schedules in the store.

```mermaid
flowchart LR

    Producer -->|"schedule.&lt;subject&gt;, recurrence* headers"| Defs[(Definitions stream)]

    Defs -->|batches, in order per schedule| Bridge

    Bridge -->|Save, versioned; ack after commit| Service[scheduling.Service]

    Service -->|due occurrences, batched| Bridge

    Bridge -->|"&lt;subject&gt;, same body, Nats-Msg-Id"| Events[(Application streams)]

    Events --> Consumers
```

- The wire contract (docs/CONTRACT.md, package `contract`) is
  CloudEvents 1.0 in binary mode. The recurrence is read from
  headers only; the body is stored and republished byte for
  byte. Messages without recurrence are acknowledged and
  ignored.
- Definitions are published under a subject prefix
  (`schedule.`) and occurrences on the subject without it, so
  consumers never see definitions and the scheduler never
  reads its own occurrences.
- The NATS adapter consumes several streams, each through the
  subject filters that belong to it, and checks that each
  consumer still exists: one deleted, or whose stream was
  recreated, is created again (from the start of a work queue
  or a new stream, otherwise from when it was last seen), and hands messages to
  workers by schedule key, so the changes of one schedule are
  processed in order. Each key slot has its queue; its worker
  starts with the first message and stops after 30 s idle,
  never two at once. A worker takes what is waiting, up to a
  batch, and the bridge applies the batch in memory and saves
  every schedule it changed in one `SaveSchedules`. Messages
  are acknowledged after the commit.
- Due occurrences are delivered (asynchronous publishes) and
  claimed only once JetStream acknowledged them. Their headers
  are stored once per definition as a template, decoded per
  occurrence into one map without copying keys or values; the
  firings and jobs of a batch are allocated together. A failed one is
  delivered again with exponential backoff; its schedule does
  not advance meanwhile. The published id is deterministic per
  occurrence, so the broker drops a repeat within its window.
- Consumers tell occurrences (`ce-hydraschedule`) from
  definitions (`ce-recurrence*`) by headers.

## The bridge

Package `bridge` translates between a broker and the
scheduler, and knows no broker: it works on its own `Message`
(subject, `Header`, body) and publishes through a `Publisher`
interface.

- **Inbound**, `Handle` takes a batch of messages, reads the
  `recurrence*` attributes of those under the prefix, applies
  their lifecycle (create, replace, pause, resume, cancel,
  delete) in memory and saves every schedule it changed in one
  write. It returns one outcome per message: ack, discard
  (breaks the contract) or retry (store failed).
- **Outbound**, `Deliver` turns due occurrences into messages
  on the subject without the prefix, same body and headers, new
  `ce-id` and `ce-time`, `ce-hydra*` attributes, and publishes
  them in one batch.
- `Key` gives the schedule key of a message, so an adapter can
  keep the changes of one schedule in order.

A transport adapter only consumes (feeding `Handle`, acking by
outcome) and publishes (implementing `Publisher`): Kafka,
RabbitMQ or Redis Streams would plug in there, leaving the
bridge, the scheduler and the store untouched.

## Transports and configuration

As with the transports of a NestJS microservice, the scheme of
`BROKER_URL` picks the adapter (`nats://n1:4222,n2:4222`: the
scheme is written once, servers after the first take it). The
configuration has two layers:

| Setting               | Meaning                                     | NATS                                           | Kafka (planned)     |
| --------------------- | ------------------------------------------- | ---------------------------------------------- | ------------------- |
| `SCHEDULE_SOURCES`    | where definitions are published             | streams                                        | topics              |
| `SCHEDULE_PREFIX`     | marks a definition; removed for occurrences | subject prefix                                 | topic prefix        |
| `SCHEDULE_GROUP`      | consumer group the replicas share           | durable consumer                               | `group.id`          |
| `SCHEDULE_START_FROM` | where a new group starts (`new`, `all`)     | deliver policy                                 | `auto.offset.reset` |
| `<TRANSPORT>_*`       | the transport's own settings                | `NATS_SUBJECTS`, `NATS_CREDS`, `NATS_TLS_*`... | `KAFKA_SASL_*`...   |

Adapters register themselves (`registerTransport`), as stores
do, receive the common settings and read their own. One
validates what only it knows: NATS requires the prefix to be
whole subject tokens (`schedule.`) and the filters to lie under
it.

## Scaling

Replicas share the store (Redis, Valkey, Dragonfly or
PostgreSQL) and the consumer group:

- The broker splits the definitions: each is delivered to one
  replica of the group. Two changes of one schedule may reach
  different replicas and be processed in either order; the
  versioned upserts (see Versioned upserts) make the outcome
  the same, since a change older than the stored one is
  rejected as stale.
- A change of a whole group is held until the consumer's ack
  floor, shared by the replicas, reaches it: every definition
  published before it is processed, wherever it went, so a
  member created right before is changed too
  (broker/nats/barrier.go).
- hydra splits the occurrences by shard (see Running several
  instances): each replica fires only the shards it owns, and
  the atomic claim keeps an occurrence unique while shards
  move.

## Shutdown

On `SIGTERM` or `SIGINT`, the process context ends and:

1. The broker consumers drain: no new definition is taken.
   Definitions already received are still processed and
   acknowledged with a context of their own, cancelled after
   `SHUTDOWN_TIMEOUT` (`natsbroker.Config.DrainTimeout`); the
   rest are acknowledged as retries and redelivered.
2. The scheduler fires no new batch. The batch under way keeps
   a context of its own for up to `SHUTDOWN_TIMEOUT`
   (`Scheduler.SetDrainTimeout`), so it is delivered and
   claimed rather than cut between the two, where its
   occurrences would be published twice.
3. `Service.Stop` waits for that, bounded by its context, and
   leaves the cluster, handing the shards over at once.
4. The broker connection drains (buffered acknowledgements
   reach the server) and closes; then the store.

Steps 1 and 2 run together from the signal on, so the whole
sequence takes `SHUTDOWN_TIMEOUT` plus 2 s per closing step at
most. What is cut past it is not lost: definitions are
redelivered and occurrences fired again, at least once. The
job queue (package `hydra`) gets the same drain from the
scheduler, and its `Stop` is bounded by its context.

```mermaid
stateDiagram-v2
    [*] --> active: create
    active --> active: create (same definition, no-op)
    active --> paused: pause
    paused --> active: resume (from now)
    active --> finished: count or end reached
    finished --> active: create (new revision)
    active --> cancelled: cancel
    paused --> cancelled: cancel
    active --> active: replace (revision n archived)
    cancelled --> active: create / replace (new revision)
    active --> tombstone: delete
    paused --> tombstone: delete
    cancelled --> tombstone: delete
    tombstone --> active: create (newer version)
```

---

# Observability

Broker-side figures (consumer lag, redeliveries, stream rates)
come from the broker's own monitoring, e.g. NATS `/jsz` and
`prometheus-nats-exporter`. `hydra-scheduler` exposes what only
hydra knows on an optional internal admin port (`ADMIN_ADDR`):

- `/livez`: process alive (`hydra-scheduler probe -live`).
- `/readyz`: broker connected, every stream consumed and store
  reachable (`probe -ready`).
- `/healthz`: ready, and no schedule's delivery stalled: its
  occurrences go out (`probe -healthy`).
- `/metrics`: messages ignored; definitions by action
  (registered, replaced, duplicate, conflict, paused, resumed,
  cancelled, deleted, unknown, stale, invalid); occurrences
  published, publish errors, retries and lateness; stalled
  schedules; occurrences claimed and claims lost; schedules in
  memory, catch-up backlog and shards owned.

Logs are structured (`log/slog`, JSON by default).

---

# Non Goals

hydra intentionally does not provide:

- Workflow engines
- DAG execution
- Event sourcing
- Distributed coordination
- Cross-cluster consensus
- Message broadcasting

hydra is a background job processing library, not a distributed workflow platform.
