# Hydra SDKs

Producer SDKs for hydra-scheduler, in **one self-contained file
per language**: copy the file into your project, rename it as
you like, and you are scheduling. No dependencies beyond the
broker client you already have.

- TypeScript: [`typescript/hydra.ts`](typescript/hydra.ts) — zero
  dependencies; `connect()` imports the nats packages, so the
  module itself loads without them (tests need none).
- Go: no file to copy. Use the Go client,
  [`gateway/client`](../gateway/client) (imported as
  `hydra_client`): the same calls over NATS or over the
  scheduler's HTTP gateway, with reads and answers when over HTTP
  (see [docs/GATEWAY.md](../docs/GATEWAY.md#go-client) and
  [examples/client](../examples/client)).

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

Three calls, the embedded library's own. Enums are frozen
objects (`DataOp.PUT`, `State.PAUSED`, ...) — never free text.

```ts
const hydra = await connect({ url: "nats://..." });
await hydra.upsertSchedule("payments.charges", {
	id: "renewal-sub-9",
	rule: onceRule(nextRenewal),
	data: subscription,
});
await hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
	op: DataOp.PUT,
	data: upgraded,
});
await hydra.updateScheduleState(
	"payments.charges",
	"renewal-sub-9",
	State.PAUSED,
);
await hydra.updateGroupState("reminders", "tenant-7", State.PAUSED);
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

- `upsertSchedule` is idempotent by id: the same schedule again
  is a no-op, a changed one replaces it (the current revision
  is archived).
- A data change is the embedded library's `DataChange`:
  `DataOp.PUT` replaces the body, `DataOp.PATCH` merges a JSON
  Merge Patch into it (JSON on both sides; a patch that is not
  an object replaces the data whole, as RFC 7386 defines), and
  `DataOp.ROLLBACK` restores the data of a former revision (`0`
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
produced it. Read them with `parseOccurrence` (TypeScript),
`contract.ParseOccurrence` (Go), or any CloudEvents SDK.

## A whole example: subscription payments

[`typescript/example-payments-producer.ts`](typescript/example-payments-producer.ts)
is a subscription billing system: a new subscription schedules
its first renewal (a once rule 30 days out), the daily dunning
sweep is a cron with a timezone, the upgrade is a `DataOp.PUT`
(only the price changes, so only the data changes), a field
correction is a `DataOp.PATCH`, a wrong change is undone with a
`DataOp.ROLLBACK`, a card on review is paused and resumed, and a
cancellation removes it. The same system in Go, producer and
consumer (with the once-rule chain: after charging a renewal,
the consumer upserts the next one with the same id), is in
[examples/client](../examples/client).

## Verify before you copy

```bash
cd sdks/typescript && node --test hydra.test.ts   # Node 22.6+
```

The suite pins the wire result header by header: what each call
sends is exactly the definition the scheduler parses, built
from the embedded library's API shapes.
