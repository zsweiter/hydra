# Changelog

Each round of improvements bumps the patch version. Both
targets ship from the same engine and are listed together:
**hydra-scheduler** (the CloudEvents scheduler in front of a
broker: `cmd/hydra-scheduler`, `bridge`, `broker/nats`) and the
**self-hosted queue** (package `hydra`: queues, schedules and
worker pools).

## 0.2.5

hydra-scheduler configuration independent of the broker, and
a graceful shutdown that finishes the work under way.

### Changed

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
  |--------------------------|---------|--------|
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
