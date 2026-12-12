# hydra-scheduler wire contract

hydra-scheduler reads recurrence definitions from broker streams and publishes
their occurrences back. Both are **CloudEvents 1.0 in binary content mode**:
every attribute travels in a header and the message body is the event's
`data`, which hydra stores and republishes **byte for byte, without reading
it**. The body can be JSON, Protobuf, Avro or anything else: hydra never
reads it, only stores it and sends it to the target. The one exception is a
`patch`, which merges JSON into a stored JSON body.

The recurrence travels in extension attributes named `recurrence*`. Messages
without them are not definitions: hydra ignores them.

## Subjects

A definition is published on the subject of its occurrences under a prefix,
`schedule.` by default (`SCHEDULE_PREFIX`):

| Definition on                                                        | Occurrences on         |
| -------------------------------------------------------------------- | ---------------------- |
| `schedule.notification.billing`                                      | `notification.billing` |
| `schedule.notification.billing` with `recurrencetarget: billing.due` | `billing.due`          |

So consumers of `notification.billing` receive occurrences and the
application's own events, never definitions, and need no filtering. Keep the
definitions in a stream of their own, ideally a work queue: hydra-scheduler is
its only consumer, and a definition is removed once it is stored.

```bash
nats stream add SCHEDULES --subjects 'schedule.>' --retention work --dupe-window 2m --defaults
```

A definition outside the prefix, or a `recurrencetarget` under it (its
occurrences would come back as definitions), is invalid. The schedule is
identified by the subject without the prefix and the `recurrenceid`, so the
same id can be reused on different subjects.

Go producers and consumers can use package
[`contract`](../contract/contract.go), which has no dependencies. The
[clients examples](../examples/clients) show the same in Rust and Node.js.

Producers and consumers can also use an official
[CloudEvents SDK](https://cloudevents.io/) with its NATS binding in binary
mode: [`contract/cetest`](../contract/cetest) checks that definitions encoded
by the Go SDK are scheduled and that occurrences decode with it. hydra itself
does not use the SDK: it reads headers and copies the body, which the SDK
would decode into an event and encode again.

## Headers per broker

| CloudEvents               | NATS JetStream        | Kafka (planned)       |
| ------------------------- | --------------------- | --------------------- |
| Attributes and extensions | header `ce-<name>`    | header `ce_<name>`    |
| `datacontenttype`         | header `content-type` | header `content-type` |
| `data`                    | message body          | record value          |

Header names are compared without case. `datacontenttype` is also accepted as
`ce-datacontenttype`, which is how the Go SDK writes it, and kept as sent.
Kafka producers should key records by `recurrenceid`, so all changes to a
schedule land in one partition, in order; the prefix applies to topics alike.

## Definitions (published by producers)

### CloudEvents attributes

| Attribute                       | Required | Use                                                                                                                                                                                                                                |
| ------------------------------- | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `specversion`                   | yes      | `1.0`                                                                                                                                                                                                                              |
| `id`                            | yes      | Unique per event. Send it as `Nats-Msg-Id` too, so JetStream drops a retried publish                                                                                                                                               |
| `source`                        | yes      | Kept and republished                                                                                                                                                                                                               |
| `type`                          | yes      | Kept and republished                                                                                                                                                                                                               |
| `subject`, `time`, `dataschema` | no       | Kept and republished                                                                                                                                                                                                               |
| `datacontenttype`               | no       | Kept and republished. `application/cloudevents+json` (structured mode) is rejected                                                                                                                                                 |
| `traceparent`, `tracestate`     | no       | [Distributed tracing extension](https://github.com/cloudevents/spec/blob/main/cloudevents/extensions/distributed-tracing.md). The trace id of `traceparent` identifies the change; without it, `id` does. Occurrences inherit both |

Any other header (the application's own) is kept and republished too.

### Recurrence attributes

| Attribute                          | Type      | Required                                | Values                                                                                                                                                                                                                |
| ---------------------------------- | --------- | --------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `recurrenceid`                     | String    | **always**, but to change a whole group | The producer's stable id of the schedule, without `#` or `                                                                                                                                                            | `, and without surrounding whitespace. Only the producer knows how to keep it consistent, so hydra never derives it |
| `recurrenceaction`                 | String    | no                                      | `create` (default), `replace`, `pause`, `resume`, `cancel`, `delete`, `put`, `patch`, `rollback`                                                                                                                      |
| `recurrencetype`                   | String    | create, replace                         | `cron`, `rrule`, `interval`, `once`                                                                                                                                                                                   |
| `recurrencerule`                   | String    | create, replace (but `once` now)        | Cron or RRULE expression; for `interval` an ISO 8601 duration (`PT30S`); for `once` an RFC 3339 time or an ISO 8601 delay from when the broker received the event (`PT10M`)                                           |
| `recurrenceoffset`                 | Duration  | no                                      | Shift of every occurrence, may be negative: `-PT5M` fires five minutes early                                                                                                                                          |
| `recurrencejitter`                 | Duration  | no                                      | Spreads occurrences over `[0, jitter)` with a fixed shift per schedule, to flatten peaks                                                                                                                              |
| `recurrencestart`, `recurrenceend` | Timestamp | no                                      | RFC 3339 bounds of the nominal occurrences. Without a start, `interval` and RRULE are anchored to when the broker received the event                                                                                  |
| `recurrencecount`                  | Integer   | no                                      | Maximum occurrences; absent or 0 = unlimited                                                                                                                                                                          |
| `recurrencetimezone`               | String    | no                                      | IANA zone (`America/Santiago`); default `UTC`, or the zone the rule names (see **Zones**)                                                                                                                             |
| `recurrencemisfire`                | String    | no                                      | What to do with occurrences missed while no scheduler ran: `skip`, `run_once` (default), `catch_up`                                                                                                                   |
| `recurrencepriority`               | Integer   | no                                      | Lower first, when several are due or catching up (default 0)                                                                                                                                                          |
| `recurrencetarget`                 | String    | no                                      | Subject to publish occurrences on; default the definition's subject without the prefix. Not under the prefix, and publishable: no wildcards (`*`, `>`), no whitespace or control characters, no empty tokens (`a..b`) |
| `recurrencegroup`                  | String    | no                                      | Puts the schedule in a group (see **Groups**); without `recurrenceid`, the group a `pause`, `resume`, `cancel` or `delete` applies to. At most 255 bytes, without whitespace, control characters or `\|`              |
| `recurrencerevision`               | Integer   | no, only `rollback`                     | The revision whose data a `rollback` restores; default the one before the current                                                                                                                                     |

**Zones** can be named in two places: `recurrencetimezone`, and the rule
itself, as an RRULE `DTSTART;TZID=Europe/Madrid:20260105T090000` (or a
`DTSTART` in UTC, `…Z`) or a cron `CRON_TZ=Europe/Madrid` prefix. Nothing is
ignored silently:

| The rule names           | `recurrencetimezone` | Result                                    |
| ------------------------ | -------------------- | ----------------------------------------- |
| no zone                  | absent / `X`         | `UTC` / `X`                               |
| a `DTSTART` without zone | absent / `X`         | `UTC` / read in `X` (RFC 5545 local time) |
| zone `Y` (TZID, CRON_TZ) | absent or `Y`        | `Y`                                       |
| zone `Y` (TZID, CRON_TZ) | `X`, not `Y`         | **discarded**: the zones conflict         |
| UTC (`DTSTART …Z`)       | absent or `UTC`      | `UTC`                                     |
| UTC (`DTSTART …Z`)       | `X`, not UTC         | **discarded**: the zones conflict         |

An RRULE `UNTIL` without zone is read in the same zone. The rule is stored
with its zone spelled out (`DTSTART;TZID=…`, `UNTIL=…Z`), which is what the
admin API shows. Headers carry one line, so `DTSTART` comes inline there
(`DTSTART=20260105T090000;FREQ=DAILY`); the `DTSTART;TZID=` line form is for
the Go API.

**Daylight saving.** Cron and RRULE times are local times of the zone, and
keep it all year: `0 8 * * *` in `America/Santiago` is 08:00 in summer (11:00
UTC) and in winter (12:00 UTC). On the days the clocks change, as RFC 5545
reads local times:

| The local time...                                  | Fires                                                      |
| -------------------------------------------------- | ---------------------------------------------------------- |
| does not exist (clocks forward: 00:30 in Santiago) | once, at the instant it would have had (01:30 summer time) |
| exists twice (clocks back: 23:30 in Santiago)      | once, the first                                            |

An `interval` is a duration, not a local time: `PT24H` drifts an hour against
the clock when it changes. For "every day at 8", use cron or RRULE.

**Zone rules change** (a country drops daylight saving, moves its dates). The
binary embeds the zone database of its Go release; `ZONEINFO` (a directory,
like `/usr/share/zoneinfo`, or an uncompressed zip) takes a newer one
without a new build. A stored next occurrence computed with the old rules,
that is no longer one of the rule's, fires at the one replacing it, and is
counted in `hydra_schedules_rezoned_total`.

**Durations** are ISO 8601 with an optional sign: `PT30S`, `PT1H30M`, `P1DT12H`,
`P2W`, `-PT5M`, `PT0.5S`. Years and months are rejected: their length varies.
They are read exactly, to the nanosecond, and must fit in about ±292 years;
longer ones are rejected instead of wrapping around.

**Rules that never match are rejected** (the definition is discarded), because
finding out that a rule has no next occurrence would mean searching until the
year 9999:

- RRULE `BYSETPOS` beyond what one period can hold (`FREQ=DAILY;BYSETPOS=2`
  with a single time a day);
- dates that do not exist (`BYMONTH=2;BYMONTHDAY=30`);
- an `INTERVAL` that never lands on the requested `BYDAY`, `BYHOUR`,
  `BYMINUTE`, `BYSECOND` or `BYMONTH`, counted from the start
  (`FREQ=HOURLY;INTERVAL=6;BYHOUR=9` starting at 10:00);
- RRULE `COUNT` above 100,000: use `recurrencecount`, which costs nothing;
- a cron `TZ=`/`CRON_TZ=` prefix without a zone or without a schedule.

A `recurrence*` attribute not listed here is an error, so a typo
(`recurrencerul`) is reported instead of silently ignored.

### Actions

| Action    | Effect                                                                                                                      | Repeated                                                                                                                                                                                                        |
| --------- | --------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `create`  | Stores the definition, revision 1                                                                                           | The same definition changes nothing. A different one under the id of a live schedule is rejected (`conflict`): send `replace`. Once the schedule ended, or after `cancel` or `delete`, it starts a new revision |
| `replace` | Archives the current revision as `<subject>\|<recurrenceid>#<n>` (status `archived`) and starts revision n+1, or creates it | The same definition changes nothing                                                                                                                                                                             |
| `pause`   | Stops firing                                                                                                                | No effect                                                                                                                                                                                                       |
| `resume`  | Continues from the next occurrence after now; those due while paused are skipped                                            | No effect                                                                                                                                                                                                       |
| `cancel`  | Stops for good; kept as history                                                                                             | No effect                                                                                                                                                                                                       |
| `delete`  | Removes the schedule, its body and its archived revisions, leaving a tombstone                                              | No effect                                                                                                                                                                                                       |

`pause`, `resume`, `cancel` and `delete` need only `recurrenceaction`,
`recurrenceid` and the required CloudEvents attributes; their body is ignored.

### Groups

A schedule created or replaced with `recurrencegroup` belongs to that group,
to change all of its schedules with one event and to count them. A group is
per subject, as an id is: `tenant-7` on `schedule.reminders` and on
`schedule.billing` are two groups. A schedule is in one group at most; moving
it to another is a `replace` (a `create` with another group is a
`conflict`, as any other difference).

To change every schedule of a group, send `pause`, `resume`, `cancel` or
`delete` with `recurrencegroup` and **without** `recurrenceid`:

```
ce-recurrenceaction: pause
ce-recurrencegroup:  tenant-7
```

| Action   | Applies to the members that are | Effect on each                                                  |
| -------- | ------------------------------- | --------------------------------------------------------------- |
| `pause`  | active                          | as a `pause` of the schedule                                    |
| `resume` | paused **by the group**         | as a `resume`: a member paused on its own stays paused          |
| `cancel` | active, paused or finished      | as a `cancel`: kept as history, still counted in the group      |
| `delete` | any but archived                | as a `delete`, with its archived revisions; it leaves the group |

- **Who is a member:** the schedules in the group when the change is
  processed, which is after every definition published before it in its
  stream: a member created right before the change is changed too. A
  schedule created in the group afterwards is not: a `create` in a paused
  group starts active.
- **Order:** each member is changed as if it received the event, with its
  version. A change of one member published after the group's wins over it,
  and one published before it and processed later is stale.
- **Waiting for what came before:** hydra-scheduler processes definitions of
  different schedules in parallel, over several instances. A change of a group
  waits, apart, until the consumer acknowledged every definition published
  before it (the stream's ack floor), for 10 s at most: past it, it applies
  anyway, and `hydra_group_barrier_timeouts_total` counts it. That takes a
  definition failing over and over, which holds the rest of the stream too.
  It costs a group change about 15 ms when idle, nothing else.
- **Redelivery:** a group's change applies page by page (500 members) and is
  acknowledged after the last page. Redelivered after a failure halfway, it
  skips the members it already changed.
- **Not allowed:** `recurrencegroup` on a `pause`, `resume`, `cancel` or
  `delete` _with_ `recurrenceid` (it would read as the whole group by
  mistake), on `put`, `patch` or `rollback`, and a `create` or `replace`
  without `recurrenceid`. All are discarded as invalid.

Occurrences of a member carry `hydragroup`. `hydra-scheduler group <subject>
<group>` counts a group's schedules by status and lists them.

### Changing only the data

`put`, `patch` and `rollback` change the data of a live schedule (the body its
occurrences carry) and nothing else: the rule, the progress (occurrences fired,
next one), the headers and the state (a paused schedule stays paused) are kept.
They carry no rule attribute: one is an error, so a rule change is never
silently ignored (send `replace` for that).

| Action     | Body                                                                    | New data                                                                                                                                 |
| ---------- | ----------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `put`      | The new data                                                            | The body, byte for byte                                                                                                                  |
| `patch`    | A JSON Merge Patch ([RFC 7386](https://www.rfc-editor.org/rfc/rfc7386)) | The stored data with the patch merged: members replaced, `null` removes one. Both must be JSON; the result is re-encoded, members sorted |
| `rollback` | Ignored                                                                 | The data of revision `recurrencerevision`, or of the one before the current                                                              |

The body of a `create`, `replace` or `put` is opaque: any format, any bytes.
`patch` is the one action that reads data, so both its body and the stored
data must be JSON; a patch of data in another format is discarded (convert
with a `put` first). Its result is always JSON, so a schedule whose data is
protobuf can never be patched by accident.

The size has two bounds, and the effective one is the tighter: the broker's
(`max_payload`, 1 MiB by default on NATS) and the scheduler's own `MAX_DATA`
(1 MiB by default, in-process and transport-independent). A body over the
scheduler's bound is discarded (term), never stored. Keep `MAX_DATA` at or
under the broker's limit: a stored body that the broker would reject on
publish would leave its schedule retrying forever.

Each change archives the current revision as `<subject>|<recurrenceid>#<n>` and
makes revision n+1, as `replace` does, so any revision is a `rollback` away
while it is kept. Retention, whichever runs out first: `HISTORY_TTL` (7 days by
default) deletes old records by age, and `HISTORY_REVISIONS` (3 by default)
keeps only the newest 3 archived revisions of each schedule, so history is
bounded even under constant change. A rollback to a revision past the retention
is discarded (`revision not found`). A rollback does not undo history: it is a
new revision with old data, like `git revert`. A change that leaves the data as
it is (a `put` of the same body, a `patch` already applied) makes no revision.

When it applies: occurrences published after the change carry the new data and
the new `hydrarevision`, those already published stay as they were. hydra holds
no more than the next occurrence of a schedule, built when it is due, so there
is nothing in between to rewrite.

Two changes of one schedule apply in the order the stream stored them; one
older than the stored change is ignored. Send the patches of a schedule from one
producer, in order, or merge them in one: a patch never reapplies over a newer
one.

A change of a finished or cancelled schedule, a `patch` of data that is not
JSON, or a `rollback` to a revision not kept is discarded (term). One for an
id not found yet is redelivered for 30 s, as `pause` is.

"The same definition" is recognised by a fingerprint of the recurrence
attributes (but the action), `type`, `source`, `datacontenttype`, the target
subject and the body. Event ids, times and traces are left out, so a retry with
a new event id is still a repeat.

### Example (NATS CLI)

```bash
nats pub schedule.notification.billing \
  -H ce-specversion:1.0 -H ce-id:01JD0K7Q2X -H Nats-Msg-Id:01JD0K7Q2X \
  -H ce-source:/billing -H ce-type:com.acme.charge.due \
  -H ce-recurrenceid:sub-9 -H ce-recurrencetype:cron \
  -H 'ce-recurrencerule:0 9 * * *' -H ce-recurrencetimezone:America/Santiago \
  -H ce-recurrenceoffset:-PT5M \
  -H content-type:application/x-protobuf \
  -H ce-traceparent:00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01 \
  < charge.pb

nats pub schedule.notification.billing \
  -H ce-specversion:1.0 -H ce-id:01JD0K9A11 -H ce-source:/billing -H ce-type:com.acme.charge.due \
  -H ce-recurrenceid:sub-9 -H ce-recurrenceaction:pause ''

nats pub schedule.notification.billing \
  -H ce-specversion:1.0 -H ce-id:01JD0KB7C4 -H ce-source:/billing -H ce-type:com.acme.charge.due \
  -H ce-recurrenceid:sub-9 -H ce-recurrenceaction:rollback -H ce-recurrencerevision:1 ''
```

## Occurrences (published by hydra-scheduler)

The body is the definition's, byte for byte. The headers are the definition's,
with every `recurrence*` attribute removed, and:

| Attribute                                                           | Value                                                                                                                                                                          |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `id`                                                                | Deterministic per occurrence: `<subject>\|<recurrenceid>@<nominal time in Unix nanoseconds>`. Also the `Nats-Msg-Id`, so the stream drops a repeat within its duplicate window |
| `time`                                                              | When it was published                                                                                                                                                          |
| `hydraschedule`                                                     | The `recurrenceid`                                                                                                                                                             |
| `hydraoccurrence`                                                   | Nominal time, RFC 3339, without offset or jitter                                                                                                                               |
| `hydrarevision`                                                     | The revision of the definition that produced it                                                                                                                                |
| `hydratrace`                                                        | The trace id of the change that made that revision                                                                                                                             |
| `hydragroup`                                                        | The `recurrencegroup` of the definition; absent when it has none                                                                                                               |
| `traceparent`, `tracestate`                                         | Inherited from the definition, so occurrences join the trace of whoever created the schedule                                                                                   |
| `source`, `type`, `subject`, `datacontenttype`, application headers | As in the definition                                                                                                                                                           |

Consumers need not tell occurrences apart: definitions never reach their
subjects. They should handle occurrences idempotently, keyed by `id`; the
`hydra*` attributes are there to know where an occurrence comes from.

## What hydra-scheduler does with each message

| Message                                                                                                                                                                                       | Action                                                                   | Log                                    | Metric                                                           |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ | -------------------------------------- | ---------------------------------------------------------------- |
| No `ce-recurrence*` header (any other event, an occurrence published under the prefix by hand, or a structured-mode event: its attributes are in the body)                                    | ack, ignore                                                              | `debug`                                | `hydra_messages_ignored_total`                                   |
| Outside the prefix, `recurrencetarget` under it, recurrence headers with a structured-mode content type, missing required attribute, unknown `recurrence*`, bad value, a body over `MAX_DATA` | term (not redelivered)                                                   | `warn` with the reason                 | `hydra_definitions_total{result="invalid"}`                      |
| `create` for a live schedule with another definition                                                                                                                                          | term                                                                     | `warn`                                 | `hydra_definitions_total{result="conflict"}`                     |
| `pause`/`resume`/`put`/`patch`/`rollback` for an unknown id                                                                                                                                   | redelivered for 30 s (its create may be processing elsewhere), then term | `debug` while redelivered, then `warn` | `hydra_definitions_total{result="unknown"}`                      |
| `put`/`patch`/`rollback` of an ended schedule, `rollback` to a revision not kept                                                                                                              | term                                                                     | `warn` with the reason                 | `hydra_definitions_total{result="invalid"}`                      |
| `pause`/`resume`/`cancel`/`delete` of a whole group (`recurrencegroup` without `recurrenceid`)                                                                                                | applied to every member, then ack; redelivered if the store fails        | `info` with the members changed        | `hydra_group_changes_total`, `hydra_group_members_changed_total` |
| Older than the stored change (when the stream stored it)                                                                                                                                      | ack, ignore                                                              | `debug`                                | `hydra_definitions_total{result="stale"}`                        |
| Valid                                                                                                                                                                                         | stored, then ack                                                         | `debug`                                | `hydra_definitions_total` by result                              |
| The store fails                                                                                                                                                                               | redelivered                                                              | `error`, once per batch                | `hydra_store_errors_total{component="consumer"}`                 |

Definitions are stored in batches: a message is acknowledged only after the
batch holding it is durable in the store, so an acknowledged definition is
never lost. An occurrence is claimed (its schedule advanced) only after the
broker acknowledged its publish; until then it is published again with
exponential backoff, so an occurrence is never lost either.

## Guarantees

- **No loss.** Definitions are acknowledged after the store commits;
  occurrences are claimed after the broker acknowledges them.
- **No visible duplicates** within the stream's duplicate window: the
  occurrence id is deterministic, and JetStream drops a repeat. A repeat is
  published when an occurrence was published but its claim failed, for example
  while the store is unreachable; widen the stream's `duplicate_window` if that
  can last longer than two minutes.
- **Order per schedule.** Changes carry as a version when the stream stored
  them; one older than the stored change is ignored, so instances processing
  messages out of order converge on the newest. Unlike the stream sequence,
  that time keeps growing when the stream is recreated or definitions move to
  another stream. It comes from the NATS server's clock: two changes of one
  schedule stored within a clock step back (or, in a cluster, across a
  leader change between servers whose clocks differ) could be applied out
  of order.
- **Consumers recover.** A consumer deleted, or whose stream was recreated,
  is created again within `CheckInterval` (10 s) or as soon as heartbeats
  stop: from the start of a work queue or a new stream, otherwise from when it
  was last seen (a redelivered change is recognised and ignored). Meanwhile
  `/readyz` fails and `hydra_streams_down` counts it.
