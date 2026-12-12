// The producer SDK of hydra-scheduler, in one self-contained
// file with no dependencies: copy it into your project and
// import it as you like.
//
// This is the embedded API of the hydra library, based on it,
// for the scheduler-only deployment. With hydra embedded, your
// process runs the scheduler, the workers and the producer
// against its own storage. With hydra-scheduler deployed on its
// own, your process only produces: this client speaks the same
// language as the embedded one — a queue, a schedule with a
// rule, a DataChange with a DataOp — and carries every call to
// the scheduler over the broker as a definition event. The wire
// contract (docs/CONTRACT.md) never shows through: no headers,
// no subjects with prefixes, no CloudEvents.
//
// Three calls, the embedded library's own:
//
//	import { connect, DataOp, State, onceRule, cronRule } from "./hydra.ts";
//
//	// Create a client once, at startup.
//	const hydra = await connect({ url: "nats://127.0.0.1:4222" });
//
//	// A subscription charges on its renewal day, in 30 days.
//	// Upsert is idempotent by id: sending it again changes
//	// nothing, changing it replaces the schedule.
//	await hydra.upsertSchedule("payments.charges", {
//		id: "renewal-sub-9",
//		rule: onceRule(nextRenewal),
//		data: subscription,
//	});
//
//	// Only the price changes: only the data changes.
//	await hydra.changeScheduleData("payments.charges", "renewal-sub-9", {
//		op: DataOp.PUT,
//		data: upgraded,
//	});
//
//	// A card flagged for review: nothing fires until it resumes.
//	await hydra.updateScheduleState("payments.charges", "renewal-sub-9", State.PAUSED);
//
// The queue is the subject your consumers subscribe to: the
// scheduler publishes an occurrence there every time the rule
// fires, next to your regular events. Consumers stay ordinary
// consumers; read where an occurrence comes from with
// parseOccurrence, or with any CloudEvents SDK.
//
// This SDK is only about schedules: upserting them, changing
// their data and their state. Publishing a plain event on a
// subject is your broker client's job, as it always was.
//
// The scheduler never reads your data: it stores it and
// republishes it byte for byte, whatever its format (JSON,
// Protobuf, Avro...). The one exception is DataOp.PATCH, which
// merges JSON (RFC 7386) and therefore needs JSON on both
// sides.

/** Prefix of the subjects definitions are published on. */
export const DEFINITION_PREFIX = "schedule.";

/** Default source of the definition events a client sends. */
export const DEFAULT_SOURCE = "hydra.producer";

/** How a schedule fires. */
export const ScheduleType = Object.freeze({
	CRON: "cron",
	RRULE: "rrule",
	INTERVAL: "interval",
	ONCE: "once",
} as const);
export type ScheduleType = (typeof ScheduleType)[keyof typeof ScheduleType];

/** What happens to occurrences missed while no scheduler ran.
 * SKIP is the default. */
export const MisfirePolicy = Object.freeze({
	SKIP: "skip",
	RUN_ONCE: "run_once",
	CATCH_UP: "catch_up",
} as const);
export type MisfirePolicy = (typeof MisfirePolicy)[keyof typeof MisfirePolicy];

/** How a data change computes the new data of a schedule. The
 * embedded library's own enum. */
export const DataOp = Object.freeze({
	PUT: "put",
	PATCH: "patch",
	ROLLBACK: "rollback",
} as const);
export type DataOp = (typeof DataOp)[keyof typeof DataOp];

/** Where a schedule is. */
export const State = Object.freeze({
	ACTIVE: "active",
	PAUSED: "paused",
	CANCELLED: "cancelled",
	REMOVED: "removed",
} as const);
export type State = (typeof State)[keyof typeof State];

/** Says when a schedule fires. Build one with cronRule,
 * rruleRule, onceRule or intervalRule, and shape it with the
 * with* functions. */
export interface ScheduleRule {
	type: ScheduleType;
	/** The cron or RRULE expression. */
	expression?: string;
	/** The fixed interval, in ms, for INTERVAL. */
	intervalMs?: number;
	/** Bounds the first occurrence (and is when a once rule
	 * fires); endAt bounds the last. */
	startAt?: Date;
	endAt?: Date;
	/** IANA zone of the rule; UTC by default. Ignored for ONCE. */
	timezone?: string;
	/** Shift of every occurrence in ms; negative fires early. */
	offsetMs?: number;
}

export function cronRule(expression: string): ScheduleRule {
	return { type: ScheduleType.CRON, expression };
}

export function rruleRule(expression: string): ScheduleRule {
	return { type: ScheduleType.RRULE, expression };
}

/** A rule that fires a single time at at. */
export function onceRule(at: Date): ScheduleRule {
	return { type: ScheduleType.ONCE, startAt: at };
}

export function intervalRule(ms: number): ScheduleRule {
	return { type: ScheduleType.INTERVAL, intervalMs: ms };
}

export function withTimezone(rule: ScheduleRule, tz: string): ScheduleRule {
	return { ...rule, timezone: tz };
}

export function withOffset(rule: ScheduleRule, ms: number): ScheduleRule {
	return { ...rule, offsetMs: ms };
}

export function withStartAt(rule: ScheduleRule, start: Date): ScheduleRule {
	return { ...rule, startAt: start };
}

export function withEndAt(rule: ScheduleRule, end: Date): ScheduleRule {
	return { ...rule, endAt: end };
}

/** Defines a recurring job template. It never executes work
 * itself: the scheduler publishes an occurrence on its queue
 * every time the rule fires. */
export interface JobSchedule {
	/** Your stable id of the schedule: consumers see it as
	 * hydraschedule on every occurrence. Required, and it must
	 * not contain '#' or '|', or surrounding spaces. */
	id: string;

	/** Says when it fires. */
	rule: ScheduleRule;

	/** The body every occurrence carries: opaque, stored and
	 * republished byte for byte. */
	data?: Uint8Array;

	/** How missed occurrences are handled; SKIP by default. */
	misfirePolicy?: MisfirePolicy;

	/** Ranks due schedules: lower fires first. */
	priority?: number;

	/** Limits the occurrences; 0 is unlimited. */
	maxJobs?: number;

	/** Puts the schedule in a group of its queue:
	 * updateGroupState pauses, resumes, cancels or deletes the
	 * whole group at once, and consumers see it as hydragroup on
	 * every occurrence. At most 255 bytes, without whitespace,
	 * control characters or '|'. */
	group?: string;
}

/** Changes the data of a schedule, and nothing else: its rule,
 * progress and state stay as they are. Each change makes a new
 * revision and archives the current one, so it can be rolled
 * back. */
export interface DataChange {
	/** How the new data is computed. */
	op: DataOp;

	/** The new data (PUT) or the merge patch (PATCH). */
	data?: Uint8Array;

	/** The revision whose data ROLLBACK restores; 0 restores
	 * the one before the current. */
	revision?: number;
}

export interface Config {
	/** URL of the broker; default nats://127.0.0.1:4222. */
	url?: string;
	/** Source of the definition events, for tracing; default
	 * DEFAULT_SOURCE. */
	source?: string;
	/** Prefix of the subjects definitions are published on; it
	 * must match the scheduler's SCHEDULE_PREFIX. Default
	 * "schedule.". */
	prefix?: string;
	/** Media type of the bodies you publish; default
	 * "application/octet-stream". */
	contentType?: string;
}

/** How a message goes out: the broker calls this. */
export type Publish = (
	subject: string,
	id: string,
	contentType: string,
	headers: Record<string, string>,
	data: Uint8Array | undefined,
) => Promise<void>;

/** The producer API: the embedded library's Producer calls
 * that matter to schedules, carried over the broker. Create it
 * with connect. */
export interface Client {
	/** Stores the schedule, or replaces the one the id holds
	 * (the current revision is archived and a new one starts,
	 * with this rule and data). It is idempotent by id:
	 * sending the same schedule again changes nothing — the
	 * scheduler recognises it — and sending a changed one
	 * replaces it. Occurrences are published on queue. */
	upsertSchedule(queue: string, schedule: JobSchedule): Promise<void>;

	/** Changes the data of a schedule, and nothing else: its
	 * rule, progress and state stay as they are. Each change
	 * makes a new revision and archives the current one, so it
	 * can be rolled back. */
	changeScheduleData(queue: string, scheduleID: string, change: DataChange): Promise<void>;

	/** Sets where a schedule is: ACTIVE fires it again (a
	 * paused one resumes from the next occurrence after now),
	 * PAUSED stops it, CANCELLED stops it for good keeping the
	 * record as history, and REMOVED removes the record for
	 * good. */
	updateScheduleState(queue: string, scheduleID: string, state: State): Promise<void>;

	/** Sets where every schedule of a group of queue is, as
	 * updateScheduleState does one: the schedules in the group
	 * when the scheduler processes it. ACTIVE resumes only the
	 * schedules the group paused, not those paused one by one. */
	updateGroupState(queue: string, group: string, state: State): Promise<void>;

	/** Drains the connection. */
	close(): Promise<void>;
}

/** The event id: a UUID v4, the shape CloudEvents recommends —
 * unique without a counter, and unguessable, so it cannot be
 * enumerated by an outsider. The scheduler also uses it as the
 * trace of the change when the event carries no traceparent. */
function newEventID(): string {
	const b = crypto.getRandomValues(new Uint8Array(16));
	b[6] = (b[6] & 0x0f) | 0x40; // version 4
	b[8] = (b[8] & 0x3f) | 0x80; // variant 10
	const hex = Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
	return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function validQueue(prefix: string, queue: string): void {
	if (!queue) throw new Error("the queue is required");
	if (queue.startsWith(prefix)) {
		throw new Error(`the queue ${queue} must not start with the definitions prefix ${prefix}`);
	}
	if (/[*>\s\x00-\x1f\x7f]/.test(queue)) {
		throw new Error(`the queue ${queue} must not contain wildcards, whitespace or control characters`);
	}
	if (queue.split(".").some((token) => token === "")) {
		throw new Error(`the queue ${queue} must not contain empty tokens`);
	}
}

function stateAction(state: State): string {
	const action = {
		[State.ACTIVE]: "resume",
		[State.PAUSED]: "pause",
		[State.CANCELLED]: "cancel",
		[State.REMOVED]: "delete",
	}[state];
	if (!action) throw new Error(`unknown state ${state}`);
	return action;
}

/** Checks a group as the scheduler does. */
function validGroup(group: string): void {
	if (!group) throw new Error("the group is required");
	if (new TextEncoder().encode(group).length > 255) throw new Error("the group is longer than 255 bytes");
	if (/[\s\p{Cc}|]/u.test(group)) {
		throw new Error(`the group ${JSON.stringify(group)} must not contain whitespace, control characters or '|'`);
	}
}

function validID(id: string): void {
	if (!id.trim()) throw new Error("the schedule id is required");
	if (id.trim() !== id) throw new Error("the schedule id must not have surrounding whitespace");
	if (/[#|]/.test(id)) throw new Error("the schedule id must not contain '#' or '|'");
}

/** Formats milliseconds as an ISO 8601 duration: PT30S,
 * PT1H30M, P30D, -PT5M. */
function isoDuration(ms: number): string {
	if (ms === 0) return "PT0S";
	let out = ms < 0 ? "-P" : "P";
	let rest = Math.abs(ms);
	const DAY = 86_400_000;
	if (rest >= DAY) {
		out += `${Math.floor(rest / DAY)}D`;
		rest %= DAY;
	}
	if (rest === 0) return out;
	out += "T";
	for (const [unit, size] of [["H", 3_600_000], ["M", 60_000]] as const) {
		if (rest >= size) {
			out += `${Math.floor(rest / size)}${unit}`;
			rest %= size;
		}
	}
	if (rest > 0) out += `${rest / 1000}S`;
	return out;
}

/** Builds the client around a publish function: the broker
 * wiring. connect() wires it to NATS JetStream; tests wire it
 * to a recorder. */
export function createClient(cfg: Config = {}, publish: Publish): Client {
	const prefix = cfg.prefix ?? DEFINITION_PREFIX;
	const source = cfg.source ?? DEFAULT_SOURCE;
	const contentType = cfg.contentType ?? "application/octet-stream";

	const check = (queue: string) => validQueue(prefix, queue);

	return {
		async upsertSchedule(queue, schedule) {
			check(queue);
			validID(schedule.id);
			const misfire = schedule.misfirePolicy ?? MisfirePolicy.SKIP;
			if (!Object.values(MisfirePolicy).includes(misfire)) {
				throw new Error(`unknown misfire policy ${misfire}`);
			}
			const rule = schedule.rule;
			if (!rule) throw new Error("the rule is required");
			switch (rule.type) {
				case ScheduleType.CRON:
				case ScheduleType.RRULE:
					if (!rule.expression?.trim()) throw new Error(`${rule.type} rule is required`);
					break;
				case ScheduleType.INTERVAL:
					if (!rule.intervalMs || rule.intervalMs <= 0) throw new Error("the interval must be positive");
					break;
				case ScheduleType.ONCE:
					break;
				default:
					throw new Error(`unknown schedule type ${rule.type}`);
			}
			if (rule.startAt && rule.endAt && rule.endAt < rule.startAt) {
				throw new Error("the end is before the start");
			}

			const id = newEventID();
			const headers: Record<string, string> = {
				"ce-specversion": "1.0",
				"ce-id": id,
				"ce-source": source,
				"ce-type": queue,
				// The queue is the definition's own subject without
				// the prefix, so the occurrences need no target
				// attribute.
				"ce-recurrenceid": schedule.id,
				"ce-recurrenceaction": "replace",
				"ce-recurrencetype": rule.type,
			};
			if (rule.type === ScheduleType.CRON || rule.type === ScheduleType.RRULE) {
				headers["ce-recurrencerule"] = rule.expression!;
			} else if (rule.type === ScheduleType.INTERVAL) {
				headers["ce-recurrencerule"] = isoDuration(rule.intervalMs!);
			} else if (rule.startAt && rule.startAt.getTime() !== 0) {
				headers["ce-recurrencerule"] = rule.startAt.toISOString();
			}
			if (rule.timezone) headers["ce-recurrencetimezone"] = rule.timezone;
			if (rule.offsetMs) headers["ce-recurrenceoffset"] = isoDuration(rule.offsetMs);
			if (rule.startAt && rule.type !== ScheduleType.ONCE) {
				headers["ce-recurrencestart"] = rule.startAt.toISOString();
			}
			if (rule.endAt) headers["ce-recurrenceend"] = rule.endAt.toISOString();
			if (schedule.maxJobs) headers["ce-recurrencecount"] = String(schedule.maxJobs);
			if (schedule.priority) headers["ce-recurrencepriority"] = String(schedule.priority);
			// The policy is stated: the zero value is SKIP, and the
			// wire's default is RUN_ONCE.
			headers["ce-recurrencemisfire"] = misfire;
			if (schedule.group) {
				validGroup(schedule.group);
				headers["ce-recurrencegroup"] = schedule.group;
			}

			await publish(prefix + queue, id, contentType, headers, schedule.data);
		},

		async changeScheduleData(queue, scheduleID, change) {
			check(queue);
			validID(scheduleID);
			if (change.revision != null && change.revision < 0) {
				throw new Error("the rollback revision must be positive");
			}

			const id = newEventID();
			const headers: Record<string, string> = {
				"ce-specversion": "1.0",
				"ce-id": id,
				"ce-source": source,
				"ce-type": queue,
				"ce-recurrenceid": scheduleID,
			};
			let body = change.data;
			let bodyType = contentType;

			switch (change.op) {
				case DataOp.PUT:
					// The data is the whole new body, opaque.
					headers["ce-recurrenceaction"] = "put";
					break;
				case DataOp.PATCH: {
					// The patch is JSON: RFC 7386 needs JSON on both
					// sides.
					if (body === undefined) {
						throw new Error("the patch must be a JSON Merge Patch (RFC 7386)");
					}
					try {
						JSON.parse(new TextDecoder().decode(body));
					} catch {
						throw new Error("the patch must be a JSON Merge Patch (RFC 7386)");
					}
					headers["ce-recurrenceaction"] = "patch";
					bodyType = "application/json";
					break;
				}
				case DataOp.ROLLBACK:
					// The body is ignored: the data comes from the
					// revision.
					headers["ce-recurrenceaction"] = "rollback";
					body = undefined;
					if (change.revision) headers["ce-recurrencerevision"] = String(change.revision);
					break;
				default:
					throw new Error(`unknown data op ${change.op}`);
			}

			await publish(prefix + queue, id, bodyType, headers, body);
		},

		// A state change travels on the same subject as the
		// schedule's definitions: the scheduler groups them by
		// subject and id, so they apply in the order the stream
		// stored them. It carries nothing but the action and the
		// id; its body is ignored.
		async updateScheduleState(queue, scheduleID, state) {
			check(queue);
			validID(scheduleID);
			const action = stateAction(state);

			const id = newEventID();
			const headers: Record<string, string> = {
				"ce-specversion": "1.0",
				"ce-id": id,
				"ce-source": source,
				"ce-type": queue,
				"ce-recurrenceid": scheduleID,
				"ce-recurrenceaction": action,
			};
			await publish(prefix + queue, id, "", headers, undefined);
		},

		// A change of a whole group: the group and no id.
		async updateGroupState(queue, group, state) {
			check(queue);
			validGroup(group);
			const action = stateAction(state);

			const id = newEventID();
			const headers: Record<string, string> = {
				"ce-specversion": "1.0",
				"ce-id": id,
				"ce-source": source,
				"ce-type": queue,
				"ce-recurrencegroup": group,
				"ce-recurrenceaction": action,
			};
			await publish(prefix + queue, id, "", headers, undefined);
		},

		async close() {},
	};
}

/**
 * Connects to the broker and returns a producer whose API is
 * the embedded library's. The nats packages are imported here,
 * so this module itself stays dependency-free.
 */
export async function connect(cfg: Config = {}): Promise<Client> {
	const [{ connect }, jetstreamModule] = await Promise.all([
		import("@nats-io/transport-node"),
		import("@nats-io/jetstream"),
	]);
	const nc = await connect({ servers: cfg.url ?? "nats://127.0.0.1:4222" });
	const js = jetstreamModule.jetstream(nc);
	const client = createClient(cfg, async (subject, id, contentType, headers, data) => {
		await js.publish(subject, data ?? new Uint8Array(0), {
			headers,
			// The event id as Nats-Msg-Id: a retried publish of
			// the same event is dropped by the stream.
			msgID: id,
		});
	});
	return {
		...client,
		close: async () => {
			await client.close();
			await nc.close();
		},
	};
}

// --- Reading occurrences, on the consumer side. ---

/** Where a received event comes from. */
export interface Occurrence {
	/** The recurrenceid of its definition. */
	schedule: string;
	/** Nominal time, without offset. */
	at: Date;
	revision: number;
	trace?: string;
	/** The schedule's group, if any. */
	group?: string;
}

/** Reads an occurrence's hydra attributes; null for any other
 * event on the subject (e.g. a plain event). */
export function parseOccurrence(attrs: Record<string, string>): Occurrence | null {
	if (!("hydraschedule" in attrs)) return null;
	return {
		schedule: attrs.hydraschedule,
		at: new Date(attrs.hydraoccurrence),
		revision: Number(attrs.hydrarevision ?? 1),
		trace: attrs.hydratrace,
		group: attrs.hydragroup,
	};
}
