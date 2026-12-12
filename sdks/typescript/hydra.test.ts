// Tests of the hydra TypeScript SDK: node --test hydra.test.ts
// (Node 22.6+ runs TypeScript directly; no build step).
import test from "node:test";
import assert from "node:assert/strict";

import {
	connect, createClient,
	ScheduleType, MisfirePolicy, DataOp, State,
	cronRule, rruleRule, onceRule, intervalRule,
	withTimezone, withOffset, withStartAt, withEndAt,
	parseOccurrence, DEFINITION_PREFIX,
} from "./hydra.ts";
import type { JobSchedule, DataChange } from "./hydra.ts";

interface Wire {
	subject: string;
	id: string;
	contentType: string;
	headers: Record<string, string>;
	data?: Uint8Array;
}

/** A client publishing into a recorder, so tests inspect the
 * wire result of every call. */
function testClient(published: Wire[]) {
	return createClient(
		{ source: "hydra.producer", contentType: "application/x-protobuf" },
		async (subject, id, contentType, headers, data) => {
			published.push({ subject, id, contentType, headers, data });
		},
	);
}

function attrs(w: Wire): Record<string, string> {
	const out: Record<string, string> = {};
	for (const [k, v] of Object.entries(w.headers)) {
		if (k.startsWith("ce-")) out[k.slice(3)] = v;
	}
	return out;
}

function last(published: Wire[]): Wire {
	return published[published.length - 1];
}

// UpsertSchedule sends a replace definition on prefix+queue,
// carrying the whole rule; it is idempotent by id.
test("upsertSchedule over the wire is a replace definition on prefix+queue", async () => {
	const published: Wire[] = [];
	const hydra = testClient(published);

	const start = new Date("2026-01-01T00:00:00Z");
	await hydra.upsertSchedule("payments.charges", {
		id: "renewal-sub-9",
		rule: withEndAt(
			withStartAt(
				withOffset(withTimezone(cronRule("0 9 * * *"), "America/Santiago"), -5 * 60_000),
				start,
			),
			new Date("2026-01-31T00:00:00Z"),
		),
		data: new Uint8Array([0x08, 0x01]),
	});

	const w = last(published);
	assert.equal(w.subject, "schedule.payments.charges");
	assert.equal(w.contentType, "application/x-protobuf");
	const got = attrs(w);
	assert.equal(got.recurrenceaction, "replace");
	assert.equal(got.recurrencetype, "cron");
	assert.equal(got.recurrencerule, "0 9 * * *");
	assert.equal(got.recurrencetimezone, "America/Santiago");
	assert.equal(got.recurrenceoffset, "-PT5M");
	assert.equal(got.recurrencestart, "2026-01-01T00:00:00.000Z");
	assert.equal(got.recurrenceend, "2026-01-31T00:00:00.000Z");
	// The policy is stated: the zero value is SKIP.
	assert.equal(got.recurrencemisfire, "skip");
	assert.equal("recurrencecount" in got, false);
	assert.equal("recurrencepriority" in got, false);
});

test("the rule constructors map to the wire like the embedded library's rules", async () => {
	const cases: [string, ScheduleRule, string, string][] = [
		["cron", cronRule("*/5 * * * *"), "cron", "*/5 * * * *"],
		["rrule", rruleRule("FREQ=DAILY"), "rrule", "FREQ=DAILY"],
		["interval", intervalRule(90 * 60_000), "interval", "PT1H30M"],
		["once", onceRule(new Date("2026-06-01T09:00:00Z")), "once", "2026-06-01T09:00:00.000Z"],
	];
	for (const [name, rule, wantType, wantRule] of cases) {
		const published: Wire[] = [];
		const hydra = testClient(published);
		await hydra.upsertSchedule("q", { id: "s", rule });
		const got = attrs(last(published));
		assert.equal(got.recurrencetype, wantType, name);
		assert.equal(got.recurrencerule, wantRule, name);
	}
});

test("the misfire policy is the embedded library's enum", async () => {
	const published: Wire[] = [];
	const hydra = testClient(published);
	await hydra.upsertSchedule("q", {
		id: "s", rule: intervalRule(3600_000), misfirePolicy: MisfirePolicy.CATCH_UP,
	});
	assert.equal(attrs(last(published)).recurrencemisfire, "catch_up");

	await assert.rejects(() => hydra.upsertSchedule("q", {
		id: "s", rule: intervalRule(3600_000), misfirePolicy: "retry_forever" as MisfirePolicy,
	}));
});

// ChangeScheduleData is the embedded library's DataChange: one
// call, the op says how the new data is computed.
test("changeScheduleData: put, patch and rollback", async () => {
	const published: Wire[] = [];
	const hydra = testClient(published);

	await hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
		op: DataOp.PUT, data: new TextEncoder().encode('{"price":4990}'),
	});
	let w = last(published);
	assert.equal(w.subject, "schedule.payments.charges");
	assert.equal(w.contentType, "application/x-protobuf");
	assert.equal(new TextDecoder().decode(w.data!), '{"price":4990}');
	let got = attrs(w);
	assert.equal(got.recurrenceaction, "put");
	assert.equal(got.recurrencetype, undefined);

	await hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
		op: DataOp.PATCH, data: new TextEncoder().encode('{"plan":"business"}'),
	});
	w = last(published);
	assert.equal(w.contentType, "application/json");
	assert.equal(new TextDecoder().decode(w.data!), '{"plan":"business"}');

	await assert.rejects(() => hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
		op: DataOp.PATCH, data: new TextEncoder().encode("\x08\x96"),
	}));
	await assert.rejects(() => hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
		op: DataOp.PATCH,
	}));

	await hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
		op: DataOp.ROLLBACK, revision: 2,
	});
	got = attrs(last(published));
	assert.equal(got.recurrenceaction, "rollback");
	assert.equal(got.recurrencerevision, "2");

	// Revision 0 restores the one before the current: no
	// revision header at all.
	await hydra.changeScheduleData("payments.charges", "renewal-sub-9", { op: DataOp.ROLLBACK });
	got = attrs(last(published));
	assert.equal(got.recurrenceaction, "rollback");
	assert.equal("recurrencerevision" in got, false);

	await assert.rejects(() => hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
		op: DataOp.ROLLBACK, revision: -1,
	}));
	await assert.rejects(() => hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
		op: "bogus" as DataOp,
	}));
	await assert.rejects(() => hydra.changeScheduleData("payments.charges", "", { op: DataOp.PUT }));
});

// UpdateScheduleState maps the state enum to the state actions, on
// the same subject as the definitions.
test("updateScheduleState maps the state enum to the state actions", async () => {
	const published: Wire[] = [];
	const hydra = testClient(published);

	const want: [State, string][] = [
		[State.ACTIVE, "resume"],
		[State.PAUSED, "pause"],
		[State.CANCELLED, "cancel"],
		[State.REMOVED, "delete"],
	];
	for (const [state, action] of want) {
		await hydra.updateScheduleState("payments.charges", "renewal-sub-9", state);
		const w = last(published);
		assert.equal(w.subject, "schedule.payments.charges");
		const got = attrs(w);
		assert.equal(got.recurrenceaction, action);
		assert.equal(got.recurrenceid, "renewal-sub-9");
		assert.equal(w.data, undefined);
	}

	await assert.rejects(() => hydra.updateScheduleState("payments.charges", "renewal-sub-9", "bogus" as State));
	await assert.rejects(() => hydra.updateScheduleState("payments.charges", "", State.PAUSED));
});

test("what the scheduler would reject, the client rejects first", async () => {
	const published: Wire[] = [];
	const hydra = testClient(published);

	const bad: JobSchedule[] = [
		{ id: "" },
		{ id: " id " },
		{ id: "a#1" },
		{ id: "a|b" },
		{ id: "s", rule: cronRule("") },
		{ id: "s", rule: intervalRule(0) },
		{ id: "s", rule: { type: "bogus" as ScheduleType } },
	];
	for (const schedule of bad) {
		await assert.rejects(() => hydra.upsertSchedule("q", schedule), String(schedule.id));
	}
	for (const queue of ["", "payments.*", "schedule.x", "a..b", "a b"]) {
		await assert.rejects(() => hydra.upsertSchedule(queue, { id: "s", rule: onceRule(new Date(0)) }), queue);
	}
	// An empty once rule fires now: valid.
	await hydra.upsertSchedule("q", { id: "s", rule: onceRule(new Date(0)) });
});

test("occurrences are read back, plain events are told apart", () => {
	const occ = parseOccurrence({
		hydraschedule: "renewal-sub-9",
		hydraoccurrence: "2026-06-01T09:00:00Z",
		hydrarevision: "3",
		hydratrace: "abc",
	});
	assert.ok(occ);
	assert.equal(occ.schedule, "renewal-sub-9");
	assert.equal(occ.revision, 3);

	assert.equal(parseOccurrence({ "ce-id": "plain" }), null);
});

test("every event has a fresh id", async () => {
	const published: Wire[] = [];
	const hydra = testClient(published);
	await hydra.upsertSchedule("q", { id: "s", rule: cronRule("* * * * *") });
	await hydra.upsertSchedule("q", { id: "s", rule: cronRule("* * * * *") });
	assert.notEqual(published[0].id, published[1].id);
	assert.equal(DEFINITION_PREFIX, "schedule.");
	assert.equal(ScheduleType.CRON, "cron");
});

test("groups: a schedule carries its group, updateGroupState changes the whole group", async () => {
	const published: Wire[] = [];
	const hydra = testClient(published);

	await hydra.upsertSchedule("reminders", { id: "r1", rule: intervalRule(3_600_000), group: "tenant-7" });
	assert.equal(attrs(last(published)).recurrencegroup, "tenant-7");
	await hydra.upsertSchedule("reminders", { id: "r2", rule: intervalRule(3_600_000) });
	assert.equal(attrs(last(published)).recurrencegroup, undefined);

	const want: [State, string][] = [
		[State.ACTIVE, "resume"],
		[State.PAUSED, "pause"],
		[State.CANCELLED, "cancel"],
		[State.REMOVED, "delete"],
	];
	for (const [state, action] of want) {
		await hydra.updateGroupState("reminders", "tenant-7", state);
		const w = last(published);
		assert.equal(w.subject, "schedule.reminders");
		const got = attrs(w);
		assert.equal(got.recurrenceaction, action);
		assert.equal(got.recurrencegroup, "tenant-7");
		assert.equal(got.recurrenceid, undefined);
	}

	for (const bad of ["", "a b", "a|b", "a\u0001", "g".repeat(256)]) {
		await assert.rejects(() => hydra.updateGroupState("reminders", bad, State.PAUSED), `group ${JSON.stringify(bad)}`);
		if (bad) await assert.rejects(() => hydra.upsertSchedule("reminders", { id: "r", rule: intervalRule(1000), group: bad }));
	}
	// An empty group is no group, as in Go.
	await hydra.upsertSchedule("reminders", { id: "r3", rule: intervalRule(1000), group: "" });
	assert.equal(attrs(last(published)).recurrencegroup, undefined);

	const occ = parseOccurrence({ hydraschedule: "r1", hydraoccurrence: "2026-12-11T09:00:00Z", hydragroup: "tenant-7" });
	assert.equal(occ?.group, "tenant-7");
});
