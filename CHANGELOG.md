# Changelog

Fixes bump the patch version, new features the minor. Both
targets ship from the same engine and are listed together:
**hydra-scheduler** (the CloudEvents scheduler in front of a
broker: `cmd/hydra-scheduler`, `bridge`, `broker/nats`) and the
**self-hosted queue** (package `hydra`: queues, schedules and
worker pools).

## 0.2.7

Zones: a schedule's zone named in two places no longer
disagrees in silence, daylight saving changes neither lose nor
repeat occurrences, and a zone database update moves the
occurrences already planned. The logs show what happens.

### Changed

- Zones: a rule can name its zone in the rule itself (an RRULE
  `DTSTART;TZID=…` or `DTSTART …Z`, a cron `CRON_TZ=`/`TZ=`)
  as well as in `recurrencetimezone` or `WithTimezone`. Until
  now the rule's zone won and the other was stored anyway, so
  the schedule showed one zone and ran in another. Now, when a
  rule is received:
    - **One zone, in the rule:** it becomes the schedule's
      timezone.
    - **Two different zones:** the definition is discarded
      (contract error on `recurrencetimezone`), and
      `UpsertSchedule` fails with `hydra.ErrZoneConflict`.
      **Migration:** producers sending both must drop one or
      make them agree.
    - **A `DTSTART` or `UNTIL` without zone** (RFC 5545 local
      time) is read in the schedule's timezone; rrule-go read it
      in UTC. The rule is stored with the zone spelled out
      (`DTSTART;TZID=…`, `UNTIL=…Z`).
    - **A `recurrencestart` (`WithStartAt`) other than the
      RRULE's `DTSTART`** is discarded (contract error on
      `recurrencestart`); `UpsertSchedule` fails with
      `hydra.ErrStartConflict`. Until now `DTSTART` won in
      silence.
    - **`Local`** (the host's zone, different on each host) is
      refused anywhere: name an IANA zone or `UTC`.
    - **Stored schedules** keep their rule as stored: only rules
      received from now on are settled this way.

### Fixed

- Daylight saving (cron and RRULE in a zone with it), as RFC
  5545 reads local times:
    - **A local time that does not exist** (clocks forward:
      00:30 in Santiago on the first day of summer time) fired
      no occurrence that day; a daily RRULE lost the whole day
      (23:30 too). It now fires once, at the instant it would
      have had (01:30 summer time).
    - **A local time that exists twice** (clocks back: 23:30 in
      Santiago on the first day of winter time) fired twice
      with cron. It now fires once, the first.
    - Every other time is unchanged: 08:00 is 08:00 in summer
      and winter. Next costs the same (measured: cron 0.63 µs,
      RRULE 3.2 µs a call in Santiago, against 0.64 and 3.9 µs).
- Redis/Valkey: after a bulk import (a million definitions),
  the scheduler stopped firing. Its periodic sync read every
  schedule changed since the last one in one reply and one
  pipeline of reads, which outlasted the write timeout; the
  sync failed every few seconds without moving forward, and
  held the scheduler's loop. The changed index is now read in
  pages of 4096 (by score, so a schedule saved again meanwhile
  is not skipped) and the schedules in chunks of as many.
  SQLite and Postgres were not affected (their query has a
  limit).
- Zone database updates: a stored next occurrence is an instant
  computed with the zone rules of its day. When they change (a
  country drops or moves daylight saving, and the binary or
  `ZONEINFO` brings the new rules), it pointed to the wrong
  local time until the following occurrence. When a schedule
  loads, a next occurrence that is no longer one of its rule's
  fires at the nearest one (within 3 hours, never before the
  last run) instead, logged at `info` (`event:
schedule_rezoned`) and counted in
  `hydra_schedules_rezoned_total`. No storage change: the
  check costs one Next on load (0.5 µs cron, 2 µs RRULE), none
  per occurrence. It also settles occurrences planned before
  the daylight saving fix above. An occurrence moved earlier
  fires when its stored time loads, late by the change, under
  its misfire policy.
- Logs (hydra-scheduler):
    - A definition breaking the contract (a rule that does not
      parse, a bad or conflicting zone, a target or body
      rejected) is logged at `error` instead of `warn`, with
      `event: definition_invalid`, the `attribute` at fault when
      known, and what it asked (`recurrence_id`, `action`,
      `type`, `rule` and `timezone`, cut to 256 bytes; never its
      data).
    - Every change of a schedule (registered, paused, resumed,
      cancelled, deleted, data changed) is logged at `info`
      instead of `debug`, with its subject, action, type and
      rule. Duplicates stay at `debug`.
    - A stored rule that no longer compiles is logged at `error`
      (`event: rule_uncompilable`), once per revision instead of
      as a warning on every load.
- hydra-scheduler logs at start where its zone database comes
  from and its version (`tzdata`: `ZONEINFO=…`, `system …`,
  `embedded`; `tzdata_version`), and warns when there is none.
  Documented: `ZONEINFO` takes a newer database without a new
  image; intervals drift against the clock when it changes
  (use cron or RRULE for clock times).
- The `definition registered` log shows the zone the schedule
  runs in, the one adopted from the rule included.
- Logs (queue): dead letters at `warn`, handler panics at
  `error` with their stack, failures to record a job's outcome
  and to release an interrupted job at `error`, data changes at
  `info`. The worker pool had no logger before.

### Added

- `scheduling.NormalizeZone`, `scheduling.ErrZoneConflict`,
  `scheduling.ErrStartConflict`, `hydra.ErrZoneConflict` and
  `hydra.ErrStartConflict`.
- `Rezoned` in `scheduling.Stats`; metric
  `hydra_schedules_rezoned_total`.
- `make bench-scheduler` (`scripts/bench-scheduler.sh`,
  `examples/sustain`): the release binary on a real NATS with
  each store, under a peak (100,000 due at the same second) and
  a sustained load (1,000,000 intervals, 3,333 occurrences a
  second) and calendar rules (`examples/rules`: 200,000 cron
  with offset and RRULE, floating DTSTART included, in 8 zones
  with whole, half and three-quarter hour offsets, each
  occurrence checked against the second it must have); reports ingest, delivery rate, lateness, losses,
  repeats, CPU, memory and store size.
- `make e2e-ackflow` (`examples/ackflow`): a producer and a
  consumer that acks, naks, naks with delay, leaves unanswered
  and terminates occurrences, plus the zone rules, against a
  throwaway NATS with SQLite, run with `go run`.
- `contract.AttrError`: a contract error naming the attribute
  at fault (`errors.As`).
- `hydra.DataOp` and `hydra.DataApply` have a `String` method.

## 0.2.6

Schedules that change without touching their rule, bounded
history, and a schema that only carries what the binary uses.

### Added

- hydra-scheduler: three actions change only the data of a
  schedule (the body its occurrences carry). The rule,
  progress, headers and state stay as they were:
    - `put` replaces the data with the message's body;
    - `patch` merges a JSON Merge Patch (RFC 7386) into it, the
      only time hydra reads a body (the patch itself must be
      JSON, on both sides; a patch that is not an object
      replaces the data whole, as RFC 7386 defines);
    - `rollback` restores the data of revision
      `recurrencerevision` (new attribute), by default the one
      before the current.

    Each change archives the current revision and makes a new
    one, as `replace` does. A rollback is a new revision too,
    like `git revert`. Occurrences published afterwards carry the
    new data and `hydrarevision`.

    Rejected (term):
    - rule attributes on a data change (send `replace` to change
      the rule);
    - changes to a finished or cancelled schedule;
    - a patch of data that is not JSON;
    - a rollback to a revision no longer kept.

    The metric is `hydra_definitions_total{result="data_changed"}`,
    and `hydra-scheduler schedule` shows `data_action` and
    `restored`.

- Queue: `ChangeScheduleData` does the same for queue schedules
  (`DataPut`, `DataPatch`, `DataRollback`), with two policies:
    - `ApplyNext` (default): only occurrences generated afterwards
      carry the new data;
    - `ApplyInstant`: also rewrites the jobs already generated
      that no worker has taken, and stops the jobs running with
      the old data:
        - **Signal:** the job's context is cancelled with cause
          `hydra.ErrJobDataChanged`.
        - **Handler returns an error:** the job is released and runs
          again with the new data, without counting an attempt.
        - **Handler ignores the context and succeeds:** the job
          completes, recorded with the data it actually ran with.
        - **Latency:** jobs on the instance making the change stop at
          once, those claimed but not started there never start, and
          those on other instances stop at their next lease extension
          (every `LeaseTTL/3`). Nothing is added for this, not even
          pub/sub.
        - **Result:** `DataChangeResult.Interrupted` counts the jobs
          told to stop; one on another instance that completes first
          stays completed.

    Revisions are archived as `<id>#<n>`, and `hydra.revision` in
    the metadata reaches every job. Without a `Version`, the last
    change written wins across instances; once a schedule has a
    `Version`, data changes must carry one too.

- Storage: optional `storage.PendingJobDataUpdater`, which
  rewrites a schedule's pending jobs, and optional
  `storage.RunningJobInterrupter` (`InterruptRunningJobs`,
  `ReleaseJob`), with `storage.ErrInterrupted` returned by
  `ExtendLease`. SQLite, PostgreSQL, Redis and memory implement
  both, atomically with job claims, and the `storagetest`
  conformance suite covers them.
    - **Where the data lives:** the job record keeps the data the
      job runs with, and the lease holds the new one. Every way
      back to pending (release, retry, orphan recovery) moves the
      new data into the record. An ack or a dead letter keeps the
      data the job ran with and drops the new one. A second change
      replaces the new data, and a change back to the running data
      clears it.
    - **Cost:** claim and ack are the same SQL as before. Redis
      adds one `HDEL` per job to the ack transaction, in the same
      round trip (not benchmarked). With PostgreSQL, interleaved
      A/B runs of `ClaimAck` and `ClaimAckBatch10` (sync and
      relaxed commit) land between −10% and +9%, within noise. An
      earlier draft restored the data on ack and cost +60% there,
      so it was dropped.
    - **Schema:** SQLite and PostgreSQL get two columns on
      `ha_leases` (`interrupted`, `next_data`), added on start.
      PostgreSQL schema version 3. Redis keeps a `next_data`
      field in the job hash; the three Lua scripts that put a job
      back to pending share one `apply_next_data` function.
    - **Naming:** "interrupt" names this, so it does not mix with
      "superseded", which keeps meaning an archived revision
      (`bridge.superseded_by`, `hydra.superseded_at`).
- hydra-scheduler: bounded history. `HISTORY_REVISIONS` (3 by
  default) keeps only the newest archived revisions of each
  schedule, next to `HISTORY_TTL` (whichever runs out first), so
  a schedule under constant change cannot grow history without
  bound. A rollback to a revision past the retention is
  discarded with a clear error.
- hydra-scheduler: `MAX_DATA` (1 MiB by default, the NATS
  `max_payload` default). A definition whose body is bigger is
  discarded (term), never stored: the broker bounds what
  reaches it, and this bound makes the bridge itself safe with
  any transport, and guarantees a stored body is publishable
  back as an occurrence. Keep it at or under the broker's
  limit.
- hydra-scheduler: the schema carries only what the binary
  uses. Built with the `hydra_scheduler` tag (the Makefile and
  the image add it), SQLite and PostgreSQL create only
  `ha_schedules`, `ha_jobs`, `ha_leases` and `ha_instances` —
  no `ha_paused_queues` or `ha_dead_letters`, which belong to
  the embedded library's worker pool. A database created this
  way is completed by the first full build that opens it; in
  scheduler-only builds, an exhausted outbox job retries
  forever instead of dead-lettering. Redis needs nothing: its
  keys only exist when written.
- Producer SDKs (`sdks/`), one self-contained file per
  language, to copy into a project: `sdks/go/hydra.go` (Go, on
  `nats.go`) and `sdks/typescript/hydra.ts` (TypeScript, zero
  dependencies). The API is the embedded hydra library's
  producer over the broker, based on it: `UpsertSchedule`
  (idempotent by id), `ChangeScheduleData` (the embedded
  `DataChange`, with the `DataPut`/`DataPatch`/`DataRollback`
  ops), and `UpdateScheduleState` (`StateActive`, `StatePaused`,
  `StateCancelled`, `StateDeleted`), with the same types
  (`QueueName`, `ScheduleRule`, `CronRule`, `IntervalRule`,
  `OnceRule`, `RRuleRule`, `MisfirePolicy`). Everything
  validates with the scheduler's own rules before publishing.
  Examples: a subscription payments system (producer and
  consumer) in `sdks/go/example`.
- Adversarial test suite (`tests/fuzz`): fuzzing, stress,
  edge-case and security tests, in one module outside every
  package. It found and fixed three bugs (below), and keeps the
  regressions pinned (`tests/fuzz/README.md`).

### Changed

- Worker pool: a job generated by a schedule now gets a
  cancellable context (+~300 ns and 2 allocations per job in
  `BenchmarkProcessJob`, against the store round trips of every
  claim and ack). Jobs submitted directly are unchanged.
- `recurrenceid` must not contain `|` or surrounding
  whitespace (as it already did not contain `#`), and
  `recurrencetarget` must be a publishable subject: no
  wildcards (`*`, `>`), no whitespace or control characters, no
  empty tokens (`a..b`), and never under the definitions
  prefix. A target the broker would reject used to become a
  poison schedule: it fired, the publish failed, and the
  schedule retried forever without advancing.

### Fixed

- hydra-scheduler: an RRULE without `recurrencestart` lost its
  first occurrence when that occurrence fell on the message
  time, which is the case for any rule that does not fix the
  day or hour (`FREQ=MONTHLY;COUNT=12`, `FREQ=DAILY;COUNT=5`).
  COUNT still counted the lost occurrence, so a twelve-charge
  monthly subscription charged eleven times, and
  `FREQ=SECONDLY;COUNT=3` fired once or twice. Two causes:
    - The first occurrence was looked for strictly after the
      moment the definition was processed, a few milliseconds
      after the message. It is now looked for from the message
      time. If processing comes late (hydra down, a backlog),
      that occurrence is past due and the misfire policy decides
      on it, as for any occurrence missed while down.
    - RRULE counts in whole seconds, so the occurrence fell on
      the message time cut to the second, which comes before the
      start bound when the message time has a fraction. The
      anchor of an RRULE is now cut to the second.

    Rules that fix the day and hour (`BYMONTHDAY=5;BYHOUR=9`)
    and those with an explicit `recurrencestart` were not
    affected and behave the same: with a start in the past,
    occurrences before now are still not replayed.

- The schedule key (subject + id) was ambiguous: the pairs
  `("a|b","c")` and `("a","b|c")` shared one key, and the id
  was trimmed, so `" id "` collided with `"id"` — one producer
  could shadow another's schedule. The key is now injective for
  what the contract accepts.
- `domain.ID` did not round trip: `String`/`MarshalJSON` emit
  32-char hex, but `Parse`/`Scan`/`UnmarshalJSON` only accepted
  the 26-char canonical form. Both forms are accepted now, and
  the persisted format is unchanged.
- An occurrence whose delivery was being retried (broker down)
  kept the data it was built with, even after the schedule was
  saved again on another instance. A retry now delivers the
  data currently stored.
- Redis: `ExtendLease` reported "lease not found" when the
  extension landed on the same millisecond as the current
  expiry (`ZADD XX CH` counts no change). It now reads the
  lease back.
- The RRULE first-run test (this release) failed on a loaded
  machine: the first occurrence can be over a second in the
  past once the anchor is cut to the second, and the default
  misfire policy treated it as missed. The test uses `catch_up`.

## 0.2.5

hydra-scheduler configuration independent of the broker, and
a graceful shutdown that finishes the work under way.

### Changed

- The configuration has two layers, like the transports of a
  NestJS microservice: settings that mean the same on every
  broker, and each transport's own, prefixed with its name.
  The scheme of `BROKER_URL` picks the transport and is written
  once: `BROKER_URL=nats://n1:4222,n2:4222`. Renamed, the old
- The configuration has two layers, like the transports of a
  NestJS microservice: settings that mean the same on every
  broker, and each transport's own, prefixed with its name.
  The scheme of `BROKER_URL` picks the transport and is written
  once: `BROKER_URL=nats://n1:4222,n2:4222`. Renamed, the old
  names still working with a warning:

    | Now                   | Was              |
    | --------------------- | ---------------- |
    | `BROKER_URL`          | `NATS_URL`       |
    | `SCHEDULE_SOURCES`    | `STREAMS`        |
    | `SCHEDULE_PREFIX`     | `SUBJECT_PREFIX` |
    | `SCHEDULE_GROUP`      | `CONSUMER`       |
    | `SCHEDULE_START_FROM` | `DELIVER`        |
    | `NATS_SUBJECTS`       | `SUBJECTS`       |

    So do the `HYDRA_` names of 0.2.3. `SCHEDULE_START_FROM` now
    rejects values other than `new` and `all` (`DELIVER` took
    anything but `all` as `new`).

- The NATS adapter sits behind a transport interface in
  `cmd/hydra-scheduler`, registered like the stores, so Kafka,
  RabbitMQ or Redis Streams can be added without touching the
  bridge, the scheduler or the store. `BROKER_URL` with another
  scheme fails at start naming the transports of the build.
- A close of the NATS connection no longer logs
  `disconnected`; a lost connection still does.

### Added

- Graceful shutdown finishes the work under way instead of
  cancelling it. On `SIGTERM`, definitions already received
  are stored and acknowledged, and the batch being fired is
  published and claimed, within `SHUTDOWN_TIMEOUT` (default
  `PT5S`). Before, a batch cut between publish and claim sent
  its occurrences twice after the restart, and definitions in
  flight failed and were redelivered. Then the instance leaves
  the cluster, the broker flushes its acknowledgements, and the
  store closes. `STOPPING=1` reaches systemd when the shutdown
  starts.
- Library: `natsbroker.Config.DrainTimeout`,
  `scheduling.Config.DrainTimeout` and
  `Scheduler.SetDrainTimeout` (internal, default 5s, used by
  the job queue too). `scheduling.Service.Stop` and the job
  queue's `Stop` return when their context ends instead of
  waiting without bound.
- Docs: the bridge, transports and configuration, scaling and
  shutdown in `docs/ARCHITECTURE.md`; "Running several
  schedulers" and "Graceful shutdown" in the README.
- `docs/SCHEDULER.md`: how hydra-scheduler works, without the
  internals: a queue whose messages come back by a recurrence
  rule, its rules, managing a schedule, outages, replicas and
  why it is light, with diagrams; and a walkthrough with Docker
  Compose or systemd: a Node.js producer scheduling a monthly
  subscription charge with an RRULE, and a Go consumer.

## 0.2.4

hydra-scheduler settings without prefix, and a `probe` command.

### Changed

- Settings drop the `HYDRA_` prefix: `STREAMS`, `STORE`,
  `LOG_LEVEL`, and so on (`NATS_*` were already unprefixed).
  `HYDRA_HTTP_ADDR` becomes `ADMIN_ADDR`: the port serves the
  probes and metrics, not an API. The old names still work:
  each one set logs a warning, and the new name wins when both
  are set (a warning says the old one is ignored). The image
  sets `ADMIN_ADDR=:8080`, so a container that overrode
  `HYDRA_HTTP_ADDR` must set `ADMIN_ADDR` instead. The image, the systemd environment file, the
  scripts and the docs use the new names.
- `/healthz` now means healthy: ready, and no schedule's
  delivery stalled. It used to mean the process was alive,
  which is now `/livez`. A Kubernetes liveness probe on
  `/healthz` should move to `/livez` (or `hydra-scheduler
probe -live`), or it would restart the pod while NATS is down.
- The image's `HEALTHCHECK` runs `hydra-scheduler probe
-healthy`: `depends_on: condition: service_healthy` waits
  until the scheduler consumes and delivers.

### Added

- `hydra-scheduler probe -live | -ready | -healthy [addr]`
  checks a running scheduler on `ADMIN_ADDR` (or `addr`,
  `host:port`). It exits 0 when the check passes and 1 with the
  reason (e.g. `503 Service Unavailable: not consuming: EVENTS`).
  It replaces `hydra-scheduler healthcheck` from 0.2.3.
- `/livez`.

### Internal

- Helpers the standard library already has are gone:
  `strings.Contains`, `slices.Chunk`, `slices.Contains`,
  `strconv.Itoa` and `hash/fnv` replace their hand-written
  copies (FNV through `hash/fnv` makes no allocations and costs
  the same). Helpers with no stdlib equivalent stay (`abs` and
  `gcd` on int, the hash finalizers, `page`, `splitList`).

## 0.2.3

hydra-scheduler packaged to run as a systemd service, and a
smaller image.

### Added

- `deploy/systemd/`: a `Type=notify` unit with its environment
  file. It runs as a dynamic user with a read-only system and a
  syscall filter, sets `MemoryMax`, keeps SQLite in its state
  directory and binds the ops port to loopback.
- systemd readiness: `READY=1` once the store is open, NATS
  connected and the schedules loaded; `STOPPING=1` on shutdown
  (no-op without `NOTIFY_SOCKET`).
- `hydra-scheduler healthcheck [url]`: exits 0 when `/healthz`
  answers 2xx. The image's `HEALTHCHECK` uses it.
- `EXTRA_TAGS` (Makefile) and the `EXTRA_TAGS` build argument
  (Dockerfile) add build tags, e.g. `pprof`.

### Changed

- The profiler (`HYDRA_PPROF_ADDR`) is only in builds with the
  `pprof` tag; release binaries are about 600 KB smaller
  (redis, amd64: 11.28 → 10.68 MB). Without the tag the
  variable is logged as ignored. `make e2e` with `E2E_PPROF=1`
  builds it in.
- The image no longer copies `httpcheck` from a third-party
  image: one dependency less.
- With the SQLite build and no `HYDRA_STORE`, the database goes
  to `$STATE_DIRECTORY/hydra.db` when systemd sets it, and to
  `hydra.db` in the working directory otherwise, as before.
- `.dockerignore` leaves out docs, scripts, examples, test data
  and local binaries: the build context went from about 34 MB
  to under 1 MB, and editing them no longer invalidates the
  build cache.

### Fixed

- The memory limit was read only from the root cgroup, so under
  systemd `MemoryMax=` was ignored and the GC had no soft limit.
  It is now read from the process's own cgroup and its
  ancestors (a slice's limit counts), cgroup v2 and v1.

## 0.2.2

Code organised by responsibility; behaviour is unchanged except
where noted under Fixed.

### Fixed

- Exponential backoff overflowed after about 50 attempts and
  retried at once, in a loop, for jobs with a high
  `MaxAttempts`. The delay now stays at `MaxMs`.
- Redis: a failed job's in-memory copy did not get its new
  `RunAt`, `Status` and `UpdatedAt`, unlike the other stores.
- The store fire-peak benchmark hid the store's optional
  interfaces (light loads, claim limit) behind a wrapper, and
  took minutes to set up; it now measures the store as the
  scheduler uses it, and sets up in batches.
- `scripts/e2e.sh` with `E2E_PPROF=1` lost the profile when the
  run ended before it; `E2E_PPROF_SECONDS` sets its length.

### Changed

- The queue and hydra-scheduler share their cluster membership
  and history purge (`internal/cluster`), and the queue now logs
  `shards rebalanced` and `history purged` as hydra-scheduler
  does.
- Rules are compiled, validated, prepared and resumed in one
  place (`internal/rule`), used by the queue, the bridge and the
  scheduler; resuming a paused schedule no longer has two
  implementations.
- Every store decides retries with `domain.Job.Fail` and reads
  job statuses with `domain.ParseJobStatus`.
- Stores share one metadata encoding (`storage/internal/codec`):
  2.3× faster than `encoding/json` (307 ns vs 704 ns, 3 allocs
  vs 8), same JSON read back. In the 100k end-to-end run its CPU
  dropped from 0.43 s to 0.18 s.
- `scheduling.Stats` has its own fields instead of embedding an
  internal type (same field names).
- Large files split by responsibility, without changing code:
  the scheduler (options, stats, events, fire, window), the
  queue (types, schedules, jobs), the bridge handler
  (lifecycle, build), the NATS broker (health, publish,
  consume) and each store (schema, jobs, schedules, cluster,
  helpers; Redis also keys, due).

### Added

- `storage/memory`: the in-memory store, now public (it was
  internal), for tests and single-process use.
- `bridge.Lifecycle`, used by `hydra-scheduler admin`.
- `domain.ParseJobStatus`, `domain.Job.Fail`.

### Deprecated

- `pkg/errors`: nothing reads its marks; a failed job is retried
  until it has used `MaxAttempts`. `pkg/utils` and the unused ID
  helpers in `domain` (`MustNewID`, `Parse`, `MustParse`,
  `NewZero`, `FromString`, `FromStringPtr`, `IfNil`, `IsZero`,
  `ZeroValue`). All are removed in 0.3.0.

## 0.2.1

### Fixed

- A cron rule with an empty `TZ=` or `CRON_TZ=` prefix, or none
  after the zone (`TZ=UTC`), panicked. It is now rejected.
  Found by fuzzing.
- An RRULE that can never match (`FREQ=DAILY;BYSETPOS=2`,
  `BYMONTH=2;BYMONTHDAY=30`, an `INTERVAL` that never lands on
  its `BYHOUR`/`BYDAY`/...) kept a CPU busy until the year 9999
  on every `Next`. It is now rejected when it is saved (queue)
  or received (broker).
- RRULE `COUNT` above 100,000 is rejected: counting that far
  cost seconds per occurrence.
- Unknown time zones are rejected for every rule type, not only
  cron.
- A panic while compiling a rule, decoding a stored header
  template or handling one broker message no longer takes the
  process down: the rule is rejected, the message discarded and
  logged, and the batch retried.
- A corrupt stored header template could index out of range.
- Durations (`PT0.1S`, `PT1.000000001S`) are parsed exactly;
  values beyond the ~292-year range, `NaN`, hex and exponents are
  rejected instead of wrapping or being rounded.
- Worker pools: a handler that panicked kept its lease extended
  by a heartbeat that never stopped, and the job was not retried
  through `OnRetry`.
- The RRULE iterator wrote shared state while computing `Next`
  (a data race once a compiled rule was shared).
- Redis Cluster: when one node did not have the claim script
  cached (`NOSCRIPT`), the whole batch was sent again, so claims
  that had already succeeded on other nodes ran twice and were
  reported as lost (their jobs stored, their occurrences never
  published by this instance).
- Redis: DLQ entries did not keep the job's payload.
- SQLite: a job dead-lettered a second time failed on its
  leftover DLQ entry; it now replaces it, as the other stores do.

### Performance

- RRULEs re-anchor at a recent period: the next occurrence of a
  rule started long ago no longer walks every occurrence since
  its start. `Next`, same machine, before → after:

    | Rule                     | 0.2.0   | 0.2.1  |
    | ------------------------ | ------- | ------ |
    | `FREQ=DAILY`, 1 year old | 68 µs   | 1.9 µs |
    | `FREQ=HOURLY`, 1 year    | 2.4 ms  | 2.4 µs |
    | `FREQ=MINUTELY`, 30 days | 12.6 ms | 2.5 µs |
    | `FREQ=SECONDLY`, 1 day   | 19.2 ms | 2.6 µs |

- Compiled cron and RRULE rules are cached and shared.
- Schedule changes reach the scheduler with the schedule as
  saved: no storage read per change, bursts coalesced, schedules
  due after the window not compiled.
- Payloads of recent revisions are cached, so a schedule firing
  often is checked against storage without reading its data
  again (stores implementing `storage.LightScheduleLoader`).
- Deleting many schedules is one batch
  (`storage.ScheduleBatchDeleter`).
- Broker: a redelivered definition is recognised before the
  occurrence is built; message headers are converted with fewer
  copies.
- Worker heartbeat: 2.4 µs / 7 allocs → 0.6 µs / 4 allocs.
- Scheduler fire: 41% fewer allocations (1.21 M → 0.71 M for
  a 100k peak, direct delivery); one timer reused by the loop.
- Broker definition handling: 53 → 37 allocations.
- hydra-scheduler end to end on NATS + SQLite, 100,000
  reminders due at once (three runs each, same machine): all
  delivered after 4.2–4.3 s (was 5.3–5.8 s), median lateness
  2.0–2.1 s (was 2.5–2.8 s). Ingest is about 7% slower
  (29–32k definitions/s, was 33k).
- SQLite: prepared statements are cached per connection
  (`_stmt_cache_size`); claims are sent one batch at a time
  (`MaxClaimConcurrency` = 1), since it has one writer.
- SQLite and PostgreSQL: window loads seek the due index as
  ranges instead of scanning every active schedule; PostgreSQL
  plans the sync query for its actual values.
- Redis: key names built once; window loads merge the shard
  indexes in order and read only the hashes they return, with
  positional `HMGET` instead of `HGETALL`.

### Added

- `storage.LightScheduleLoader`, `storage.ScheduleBatchDeleter`,
  `storage.DeleteSchedules` and `storage.ClaimConcurrencyLimiter`
  (optional store interfaces).
- `HYDRA_PPROF_ADDR`: serves pprof on its own listener.
- `HYDRA_CLAIM_CONCURRENCY` defaults to 1 with SQLite (one
  writer), 4 otherwise.
- Fuzz targets for durations, definitions, occurrences, header
  templates, broker messages, cron and RRULE (`make fuzz`), run
  nightly.
- End-to-end test of hydra-scheduler on NATS with SQLite or
  Valkey, a cluster of three with one instance killed at the
  peak (`make e2e`, `e2e-redis`, `e2e-cluster`).
- `make bench-save` / `bench-compare` (benchstat).
- Store conformance tests for light loads, batch deletes, the
  DLQ and concurrent claims; store benchmarks with realistic
  metadata and claim concurrency 1 vs 4.

### Changed

- Definitions and schedules with the rules above, previously
  accepted, are now rejected (the broker discards them; the
  queue API returns an error).
