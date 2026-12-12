// A payments producer for hydra-scheduler, in TypeScript:
// subscriptions that charge on their renewal day, and a daily
// retry sweep for the failed ones. It publishes definitions
// only; the occurrences come back on the app's own subjects,
// where a plain consumer charges.
//
// Copy hydra.ts into your project, then this file, and npm i
// @nats-io/jetstream @nats-io/transport-node. Run:
//
//	npx tsx example-payments-producer.ts   (or node 22.6+: node example-payments-producer.ts)
//
// NATS_URL env; JetStream with a SCHEDULES stream on schedule.>.
import { connect, DataOp, State, onceRule, cronRule, withTimezone, withOffset } from "./hydra.ts";

const hydra = await connect({ url: process.env.NATS_URL ?? "nats://127.0.0.1:4222" });

interface Subscription {
	id: string;
	plan: string;
	price_cents: number;
}

const encode = (data: unknown) => new TextEncoder().encode(JSON.stringify(data));

// A new subscription: it charges on its renewal day, in 30
// days, on payments.charges. Once rules chain: when this
// occurrence is charged, the consumer schedules the next one
// with the same id. Upsert is idempotent by id: resending
// changes nothing.
const sub: Subscription = { id: "sub-9", plan: "pro", price_cents: 1990 };
await hydra.upsertSchedule("payments.charges", {
	id: `renewal-${sub.id}`,
	rule: onceRule(new Date(Date.now() + 30 * 24 * 3600_000)),
	data: encode(sub),
});
console.log(`scheduled the first renewal of ${sub.id}`);

// The daily sweep for failed charges: every day at 10:00 in
// Santiago, five minutes early, with the occurrences spread
// over the hour so a fleet of schedulers does not charge in
// unison.
await hydra.upsertSchedule("payments.dunning", {
	id: "dunning",
	rule: withOffset(withTimezone(cronRule("0 10 * * *"), "America/Santiago"), -5 * 60_000),
	data: encode({ sweep: "failed-charges" }),
});
console.log("scheduled the daily dunning sweep");

// The customer upgrades: only the price changes, so only the
// data changes. The rule, the next renewal date and the state
// are kept; the next occurrence carries the new price.
await hydra.changeScheduleData("payments.charges", `renewal-${sub.id}`, {
	op: DataOp.PUT,
	data: encode({ ...sub, plan: "business", price_cents: 4990 }),
});
console.log(`re-priced ${sub.id} to business`);

// A member field changes: a merge patch, so the rest of the
// data is kept as it is.
await hydra.changeScheduleData("payments.charges", `renewal-${sub.id}`, {
	op: DataOp.PATCH,
	data: encode({ currency: "CLP" }),
});

// A change went out wrong: restore the data of the revision
// before the current one.
await hydra.changeScheduleData("payments.charges", `renewal-${sub.id}`, {
	op: DataOp.ROLLBACK,
});
console.log(`rolled back ${sub.id}`);

// A card flagged for review: nothing fires until it resumes,
// and whatever was due while paused is skipped.
await hydra.updateScheduleState("payments.charges", `renewal-${sub.id}`, State.PAUSED);
await hydra.updateScheduleState("payments.charges", `renewal-${sub.id}`, State.ACTIVE);

// The customer cancels: the schedule and its history are gone.
// (Use State.CANCELLED instead to keep it as history.)
await hydra.updateScheduleState("payments.charges", `renewal-${sub.id}`, State.REMOVED);
console.log(`cancelled ${sub.id}`);

await hydra.close();
console.log("done");
