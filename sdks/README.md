# Hydra SDKs

Producer SDKs for hydra-scheduler, in **one self-contained file
per language**: copy the file into your project, rename it as
you like, and you are scheduling. No dependencies beyond the
broker client you already have.

- Go: [`go/hydra.go`](go/hydra.go) — package `hydra`; the file's
  only import outside the standard library is `nats.go`, which a
  producer of a message broker already has.
- TypeScript: [`typescript/hydra.ts`](typescript/hydra.ts) — zero
  dependencies; `connect()` imports the nats packages, so the
  module itself loads without them (tests need none).

The API is **the embedded hydra library's producer, based on
it, over the broker**. With hydra embedded, your process runs
the scheduler, the workers and the producer against its own
storage; with hydra-scheduler deployed on its own, your process
only produces. This client speaks the same language as the
embedded one — `QueueName`, `JobSchedule`, `ScheduleRule`,
`DataChange`, `DataOp` — and carries every call to the
scheduler as a definition event. The wire contract
(docs/CONTRACT.md) never shows through: no headers, no subjects
with prefixes, no CloudEvents.

## The API in one screen

Three calls, the embedded library's own. Enums are typed
constants in Go (`DataPut`, `StatePaused`, ...) and frozen
objects in TypeScript (`DataOp.PUT`, `State.PAUSED`, ...) —
never free text.

```go
// Go
c, err := hydra.Connect(hydra.Config{URL: "nats://..."})
defer c.Close()

// Upsert: idempotent by id — sending the same schedule again
// changes nothing, changing it replaces the schedule.
err = c.UpsertSchedule(ctx, "payments.charges", hydra.JobSchedule{
	ID:   "renewal-sub-9",
	Rule: hydra.OnceRule(nextRenewal),
	Data: subscription,
})
err = c.UpsertSchedule(ctx, "payments.dunning", hydra.JobSchedule{
	ID:   "dunning",
	Rule: hydra.CronRule("0 10 * * *").WithTimezone("America/Santiago"),
	Data: sweep,
})

// Only the data changes: the rule, the next date and the state
// are kept.
err = c.ChangeScheduleData(ctx, "payments.charges", "renewal-sub-9", hydra.DataChange{
	Op:   hydra.DataPut,
	Data: upgraded,
})
err = c.ChangeScheduleData(ctx, "payments.charges", "renewal-sub-9", hydra.DataChange{
	Op:   hydra.DataPatch,
	Data: patchJSON, // a JSON Merge Patch (RFC 7386)
})
err = c.ChangeScheduleData(ctx, "payments.charges", "renewal-sub-9", hydra.DataChange{
	Op:       hydra.DataRollback,
	Revision: 0, // the one before the current
})

// Only the state changes.
err = c.UpdateScheduleState(ctx, "payments.charges", "renewal-sub-9", hydra.StatePaused)
err = c.UpdateScheduleState(ctx, "payments.charges", "renewal-sub-9", hydra.StateActive)
err = c.UpdateScheduleState(ctx, "payments.charges", "renewal-sub-9", hydra.StateCancelled) // kept as history
err = c.UpdateScheduleState(ctx, "payments.charges", "renewal-sub-9", hydra.StateDeleted)   // gone for good
```

```ts
// TypeScript — the same shapes
const hydra = await connect({ url: "nats://..." });
await hydra.upsertSchedule("payments.charges", {
	id: "renewal-sub-9", rule: onceRule(nextRenewal), data: subscription,
});
await hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
	op: DataOp.PUT, data: upgraded,
});
await hydra.updateScheduleState("payments.charges", "renewal-sub-9", State.PAUSED);
```

The queue is the subject your consumers subscribe to: the
scheduler publishes an occurrence there every time the rule
fires, next to your regular events. Every call validates with
the scheduler's own rules, so a mistake fails in your code, not
after a broker round trip.

**This SDK is only about schedules**: upserting them, changing
their data and their state. Publishing a plain event on a
subject is your broker client's job, as it always was.

Notes that matter:

- `UpsertSchedule` is idempotent by id: the same schedule again
  is a no-op, a changed one replaces it (the current revision
  is archived). The misfire policy is always stated — its zero
  value is `MisfireSkip`, as the embedded `JobSchedule`'s.
- `DataChange` is the embedded library's type: `DataPut`
  replaces the body, `DataPatch` merges a JSON Merge Patch into
  it (JSON on both sides; a patch that is not an object
  replaces the data whole, as RFC 7386 defines), and
  `DataRollback` restores the data of a former revision (`0`
  for the one before the current). Each change archives the
  current revision, so it can be rolled back.
- Every change — data and state alike — travels on the same
  subject as the schedule's definitions: the scheduler groups
  them by subject and id, so they apply in the order the stream
  stored them. The client does it; the queue argument exists
  for exactly that reason.

## What the scheduler does with it

Definitions travel on `schedule.<queue>` (a stream of its own,
work-queue retention). hydra-scheduler stores them, and
publishes an occurrence on `<queue>` every time the rule fires.
Your consumers subscribe there as always; the occurrence
carries the same body and headers, plus the `hydra*` ones
saying which schedule fired, when it was due and which revision
produced it. Read them with `hydra.ParseOccurrence` (Go) or
`parseOccurrence` (TypeScript), or with any CloudEvents SDK.

## A whole example: subscription payments

[`go/example`](go/example) is a subscription billing system:

- [`go/example/producer/main.go`](go/example/producer/main.go) —
  a new subscription schedules its first renewal (a once rule
  30 days out), the daily dunning sweep is a cron with a
  timezone, the upgrade is a `DataPut` (only the price changes,
  so only the data changes), a field correction is a
  `DataPatch`, a wrong change is undone with a `DataRollback`,
  a card on review is `StatePaused`/`StateActive`, and a
  cancellation is `StateDeleted`.
- [`go/example/consumer/main.go`](go/example/consumer/main.go) —
  the consumer of a lifetime: a plain JetStream consumer on
  `payments.>` that charges, and the one producer-like thing it
  does is the **once-rule chain**: after charging a renewal it
  upserts the next one with the same id, so a subscription
  keeps charging itself until it is paused, cancelled or
  deleted.

The same flows in TypeScript:
[`typescript/example-payments-producer.ts`](typescript/example-payments-producer.ts).

## Verify before you copy

```bash
cd sdks/go && go test ./...
cd sdks/typescript && node --test hydra.test.ts   # Node 22.6+
```

Both suites pin the wire result header by header: what each
call sends is exactly the definition the scheduler parses, and
both are built from the embedded library's API shapes.
