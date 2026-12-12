# How hydra-scheduler works

A guide to the scheduler without the internals. The wire format is in
[CONTRACT.md](CONTRACT.md), the internals in [ARCHITECTURE.md](ARCHITECTURE.md).

## The idea

Think of a queue where a message does not leave once delivered: it **comes
back**, again and again, following a rule. "Charge this subscription on the
5th of every month", "every 30 seconds", "the last Friday of each month",
"once, in ten minutes".

Message brokers such as NATS, Kafka or RabbitMQ are great at moving messages,
but they cannot hold one back and send it again on a schedule. hydra-scheduler
sits next to the broker and adds exactly that:

1. Your application publishes a message with a **recurrence rule** in its
   headers. That message is the _definition_.
2. hydra keeps it in its **agenda**.
3. Every time the rule says so, hydra publishes a **copy** of the message, the
   _occurrence_, to the destination.
4. Your consumers receive occurrences like any other message. They never see
   the definitions.

```mermaid
flowchart LR
    App["Your app"] -- "charge + rule<br/>(the 5th of every month)" --> Inbox[["schedule.payments.charge<br/>definitions"]]
    Inbox --> Hydra(("hydra<br/>agenda"))
    Hydra -- "on the 5th, a copy" --> Out[["payments.charge<br/>occurrences"]]
    Hydra -- "next month, another" --> Out
    Out --> Worker["Your consumers"]
```

The only convention is the **prefix**: a definition is published on
`schedule.<destination>`, and its occurrences go to `<destination>`. So a
definition on `schedule.payments.charge` produces messages on
`payments.charge`.

### Or over HTTP

The `-http` images take definitions over HTTP instead, with `GATEWAY_ADDR`
set: your app calls the scheduler's gateway, gets an answer once the
schedule is stored (or why it was refused), and occurrences still go to the
broker. The Go client (`gateway/client`, imported as `hydra_client`) picks
the way by itself: it pings the gateway at `Connect`, and uses HTTP if it
answers `pong`, NATS otherwise. Your code is the same either way.

```mermaid
flowchart LR
    App["Your app<br/>(hydra_client)"] -- "PUT …/schedules/charge-9<br/>charge + rule" --> GW["hydra-scheduler -http<br/>gateway"]
    GW -- "201 registered" --> App
    GW --> Hydra(("hydra<br/>agenda"))
    Hydra -- "on the 5th, a copy" --> Out[["payments.charge<br/>occurrences"]]
    Out --> Worker["Your consumers"]
```

One way or the other, never both: see
[GATEWAY.md](GATEWAY.md#hydra-scheduler-from-the-broker-or-over-http).

## The life of a schedule

A subscription billed on the 5th of every month at 9:00, Santiago time, for a
year:

```mermaid
sequenceDiagram
    participant App as Your app
    participant B as Message broker
    participant H as hydra
    participant C as Billing consumer

    App->>B: schedule.payments.charge<br/>"charge sub-42" + rule "5th, 9:00, 12 times"
    B->>H: definition
    Note over H: stored in the agenda<br/>next: the 5th, 9:00
    H-->>B: acknowledged
    loop every month, while the rule has dates left
        Note over H: ... the 5th, 9:00 ...
        H->>B: payments.charge<br/>"charge sub-42"
        B->>C: occurrence: charge the card
        Note over H: next: the 5th of next month
    end
    Note over H: 12th charge done: finished
```

The body of the message is copied as it is: hydra never opens it. The copy
carries a few extra headers that say which schedule produced it and for which
moment (`hydraschedule`, `hydraoccurrence`).

## Try it

The whole flow is a cycle: the producer publishes once, and hydra goes round
until the rule has no dates left.

```mermaid
flowchart LR
    P["Producer<br/>(Node.js)"] -- "1. charge + rule<br/>schedule.payments.charge" --> B[["Message broker<br/>(NATS)"]]
    B -- "2. hydra picks up<br/>the recurrence rule" --> H(("hydra"))
    H -- "3. saves it" --> S[("store")]
    H --> W["4. wait for<br/>the next date"]
    W --> Pub["5. publish a copy"]
    Pub -- "payments.charge" --> B
    B -- "6. occurrence" --> C["Consumer<br/>(Go): charges"]
    Pub --> Q{"dates left<br/>in the rule?"}
    Q -- "yes" --> W
    Q -- "no: COUNT, end date<br/>or a cancel" --> F(["finished"])
```

### 1. Run NATS and hydra-scheduler

With **Docker**, a `docker-compose.yml`:

```yaml
services:
    nats:
        image: nats:2.15.1-alpine
        command: ["-js", "-sd", "/data"]
        ports: ["4222:4222"]
        volumes: [nats-data:/data]

    hydra-scheduler:
        image: ghcr.io/zsweiter/hydra-scheduler:sqlite
        environment:
            BROKER_URL: nats://nats:4222
            SCHEDULE_SOURCES: SCHEDULES # the stream where definitions arrive
        volumes: [hydra-data:/data] # the agenda (SQLite)
        depends_on: [nats]
        restart: unless-stopped

volumes:
    nats-data:
    hydra-data:
```

```bash
docker compose up -d
```

Or as a **binary with systemd**, from a release (`sqlite`, `redis` or
`postgres` build; `amd64` or `arm64`):

```bash
tar -xzf hydra-scheduler-sqlite-<version>-linux-amd64.tar.gz
sudo install -m 0755 hydra-scheduler-sqlite-<version>-linux-amd64/hydra-scheduler /usr/local/bin/

# The unit and its settings, from deploy/systemd/ in this repository.
sudo install -m 0644 deploy/systemd/hydra-scheduler.service /etc/systemd/system/
sudo install -m 0640 deploy/systemd/hydra-scheduler.env /etc/hydra-scheduler.env
# Edit /etc/hydra-scheduler.env: BROKER_URL and SCHEDULE_SOURCES=SCHEDULES.

sudo systemctl daemon-reload
sudo systemctl enable --now hydra-scheduler
journalctl -u hydra-scheduler -f
```

### 2. Create the two streams

One for the occurrences your consumers read, one for the definitions hydra
reads (a work queue: a definition leaves it once hydra stored it). With the
[`nats` CLI](https://github.com/nats-io/natscli):

```bash
nats stream add PAYMENTS --subjects 'payments.>' --defaults
nats stream add SCHEDULES --subjects 'schedule.>' --retention work --defaults
```

hydra waits for `SCHEDULES` to exist, so the order does not matter.

### 3. A consumer in Go

```go
// consumer/main.go
//   go get github.com/nats-io/nats.go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Drain()
	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}

	// A plain durable consumer on the stream of the occurrences:
	// nothing hydra-specific. Definitions never arrive here.
	cons, err := js.CreateOrUpdateConsumer(ctx, "PAYMENTS", jetstream.ConsumerConfig{
		Durable:   "billing",
		AckPolicy: jetstream.AckExplicitPolicy,
	})
	if err != nil {
		log.Fatal(err)
	}

	cc, err := cons.Consume(func(m jetstream.Msg) {
		h := m.Headers()
		// The occurrence is your message, plus where it comes from.
		log.Printf("%s schedule=%s due=%s body=%s",
			m.Subject(), h.Get("ce-hydraschedule"), h.Get("ce-hydraoccurrence"), m.Data())

		// Charge idempotently, with ce-id as the payment
		// provider's idempotency key: in rare cases (a crash right
		// after publishing) an occurrence arrives twice, and a
		// customer must never be charged twice.
		m.Ack()
	})
	if err != nil {
		log.Fatal(err)
	}
	defer cc.Stop()

	<-ctx.Done()
}
```

### 4. A producer in Node.js

It subscribes customer `c-7` to a yearly plan billed monthly: the 5th of every
month at 9:00, Santiago time, twelve times. The rule is an
[RRULE](https://datatracker.ietf.org/doc/html/rfc5545#section-3.3.10), the
recurrence format of calendars:

```js
// producer.mjs: Node.js 20+
//   npm install @nats-io/transport-node @nats-io/jetstream
import { connect, headers } from "@nats-io/transport-node";
import { jetstream } from "@nats-io/jetstream";
import { randomUUID } from "node:crypto";

const nc = await connect({
	servers: process.env.NATS_URL ?? "nats://localhost:4222",
});
const js = jetstream(nc);

// A normal CloudEvent in binary mode: its attributes are headers.
const h = headers();
h.set("ce-specversion", "1.0");
h.set("ce-id", randomUUID());
h.set("ce-source", "/billing");
h.set("ce-type", "com.acme.subscription.charge");
h.set("content-type", "application/json");

// The recurrence: also headers. The id is yours, and later
// changes (pause, cancel...) refer to it.
h.set("ce-recurrenceid", "sub-42");
h.set("ce-recurrencetype", "rrule");
// The 5th of every month at 9:00, twelve times: a yearly plan
// billed monthly.
h.set(
	"ce-recurrencerule",
	"FREQ=MONTHLY;BYMONTHDAY=5;BYHOUR=9;BYMINUTE=0;BYSECOND=0;COUNT=12",
);
h.set("ce-recurrencetimezone", "America/Santiago");

// The body is yours: hydra copies it as is into every occurrence.
const body = {
	subscription: "sub-42",
	customer: "c-7",
	plan: "pro",
	amount: 19990,
	currency: "CLP",
};

// schedule.<destination>: occurrences will go to payments.charge.
await js.publish("schedule.payments.charge", JSON.stringify(body), {
	headers: h,
});
console.log("scheduled sub-42");
await nc.close();
```

To stop it before its end (the customer unsubscribed), publish the same id
with an action (same imports and connection as above, before `nc.close()`):

```js
const c = headers();
c.set("ce-specversion", "1.0");
c.set("ce-id", randomUUID());
c.set("ce-source", "/billing");
c.set("ce-type", "com.acme.subscription.charge");
c.set("ce-recurrenceid", "sub-42");
c.set("ce-recurrenceaction", "cancel"); // or pause, resume, delete
await js.publish("schedule.payments.charge", "", { headers: c });
```

Run the consumer, then the producer:

```bash
go run ./consumer &
node producer.mjs
```

On the 5th of each month at 9:00 the consumer prints something like:

```text
payments.charge schedule=sub-42 due=2026-12-05T12:00:00Z body={"subscription":"sub-42","customer":"c-7","plan":"pro","amount":19990,"currency":"CLP"}
```

After the twelfth charge the schedule is finished and nothing more is sent.
To see it within seconds instead, set `ce-recurrencetype` to `interval`,
`ce-recurrencerule` to `PT2S` and `ce-recurrencecount` to `3`.

Publishing a **different** definition with the same id is rejected, so a
retry never overwrites a schedule by accident. To change the rule, publish it
with `ce-recurrenceaction: replace`; to change only what it carries, see
[Changing what it carries](#changing-what-it-carries).

More complete clients, in Go, Rust and Node.js, with a module implementing the
contract, are in [examples/clients](../examples/clients).

## Recurrence rules

| Type       | Use it for                      | Example                                               |
| ---------- | ------------------------------- | ----------------------------------------------------- |
| `once`     | a single delivery, later        | `PT10M` (in ten minutes), or a date                   |
| `interval` | a fixed period                  | `PT30S` (every 30 seconds)                            |
| `cron`     | clock times                     | `0 9 * * MON-FRI` (weekdays at 9:00)                  |
| `rrule`    | calendars (iCalendar, RFC 5545) | `FREQ=MONTHLY;BYDAY=-1FR` (last Friday of each month) |

Any rule can be refined:

| Option      | What it does                                                          |
| ----------- | --------------------------------------------------------------------- |
| timezone    | a zone (`America/Santiago`), DST included; or the rule's own TZID     |
| start / end | only between two dates                                                |
| count       | stop after so many occurrences                                        |
| offset      | move every occurrence: `-PT5M` is five minutes early                  |
| jitter      | spread occurrences a little, so thousands at 9:00 do not land at once |
| priority    | which go first when many are due together                             |
| target      | send occurrences somewhere other than the default destination         |

Cron and RRULE times are local times: `0 8 * * *` in `America/Santiago` is
08:00 in summer and in winter. On the day the clocks go forward, a time that
does not exist (00:30) fires once at the instant it would have had; when they
go back, a time that repeats fires once. An `interval` is a duration, so
`PT24H` drifts an hour against the clock when it changes: use cron or RRULE for
clock times. See [the contract](CONTRACT.md#recurrence-attributes).

## Managing a schedule

Changes are messages too, on the same subject, with the schedule's id and an
action. There is no API to call: everything goes through the broker, so every
change is ordered and traceable.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Active: create
    Active --> Paused: pause
    Paused --> Active: resume
    Active --> Active: replace (new version)
    Active --> Active: put / patch / rollback (new data)
    Active --> Finished: end or count reached
    Active --> Cancelled: cancel
    Paused --> Cancelled: cancel
    Active --> [*]: delete
    Cancelled --> [*]: delete
```

- **create**: a new schedule. Publishing the same definition again does
  nothing, so retries are safe.
- **replace**: a new version of the rule or the message. The old one is kept
  in the history.
- **put / patch / rollback**: new data only, the rule untouched (below).
- **pause / resume**: stop and restart the occurrences. On resume it continues
  from now, without sending what it skipped.
- **cancel / delete**: end it, keeping it in the history (cancel) or
  removing it (delete).

The history (finished, cancelled and replaced versions) is kept for 7 days by
default, and `hydra-scheduler schedules` / `schedule` show it.

### Changing what it carries

The customer of `sub-42` moves to another plan in month four. The rule is
still right (the 5th at 9:00, twelve times, four already charged); only the
amount changes. A `patch` changes just that, and the schedule goes on where it
was:

```js
const p = headers();
p.set("ce-specversion", "1.0");
p.set("ce-id", randomUUID());
p.set("ce-source", "/billing");
p.set("ce-type", "com.acme.subscription.charge");
p.set("ce-recurrenceid", "sub-42");
p.set("ce-recurrenceaction", "patch");
// A JSON Merge Patch: only the fields that change; null removes one.
await js.publish(
	"schedule.payments.charge",
	JSON.stringify({ plan: "business", amount: 29990 }),
	{ headers: p },
);
```

From the next charge on, the body is
`{"amount":29990,"currency":"CLP","customer":"c-7","plan":"business","subscription":"sub-42"}`.

| Action     | What you send                          | The data afterwards                                       |
| ---------- | -------------------------------------- | --------------------------------------------------------- |
| `put`      | The whole new body                     | Exactly what you sent                                     |
| `patch`    | Only the fields that change (JSON)     | The stored body with those fields changed                 |
| `rollback` | Nothing (`ce-recurrencerevision: <n>`) | The body of version `n`, or of the one before the current |

Each change is a new version and the old one goes to the history, so a mistake
is one `rollback` away (while the history keeps it, 7 days by default).
`hydrarevision` on every occurrence tells which version it carried.

What it changes, and what it does not:

- Charges sent from now on carry the new data. Those already sent stay as they
  were: they are already in the broker, and hydra never holds more than the
  next one.
- The rule, the charges counted, the next date, the headers, and a pause stay
  as they were. To change the rule, use `replace`.
- Send the changes of a schedule from one place, in order: they apply in the
  order the broker received them.

## When something goes wrong

**hydra was stopped** (a deploy, a crash). When it comes back, each schedule
decides what to do with the occurrences it missed, with its misfire policy:

| Policy               | After an outage of three hours, an hourly schedule... |
| -------------------- | ----------------------------------------------------- |
| `run_once` (default) | sends one occurrence now, then goes on as usual       |
| `skip`               | sends nothing for the gap, waits for the next hour    |
| `catch_up`           | sends the three missed occurrences, in order          |

**The broker is down.** Nothing is lost: hydra keeps trying to publish, waiting
a bit longer each time, and the schedule does not move forward until the
broker accepts the occurrence.

**Could a message arrive twice?** Rarely, yes: if hydra stops right after
publishing and before writing it down. Each occurrence has a fixed id, so NATS
drops the repeat within its duplicate window. Consumers should still treat the
id as the key and ignore one they have already handled.

**A country changed its daylight saving rules.** hydra embeds the zone
database of its Go release, and logs at start which one it uses (`tzdata`,
`tzdata_version`). To take a newer one without a new image, mount it and set
`ZONEINFO` (for example `-v /usr/share/zoneinfo:/zoneinfo:ro -e
ZONEINFO=/zoneinfo`). Occurrences already planned with the old rules move to
the corrected time when they load; `hydra_schedules_rezoned_total` counts
them.

**Stopping cleanly.** On a normal stop (`SIGTERM`), hydra finishes what it is
doing (up to 5 seconds by default) before leaving, so a planned deploy does
not cause repeats.

## Several replicas

hydra scales like a group of workers on a queue: start more replicas with the
same store and they share the work.

```mermaid
flowchart LR
    Inbox[["schedule.*<br/>definitions"]] --> R1 & R2 & R3
    subgraph hydra["hydra replicas, one shared store"]
        R1(("replica 1<br/>agenda A"))
        R2(("replica 2<br/>agenda B"))
        R3(("replica 3<br/>agenda C"))
    end
    R1 & R2 & R3 --> Out[["occurrences"]]
```

- **Definitions** are shared out by the broker, like messages among the
  workers of a queue.
- **The agenda** is split in parts, and each replica fires only its own.
- **A replica that stops** hands its part over at once; one that crashes,
  within about 15 seconds. The others take it over.
- **No double sends** while parts move: before publishing, a replica claims
  the occurrence in the store, and only one claim can win.

Several replicas need a shared store: Redis (or Valkey, Dragonfly) or
PostgreSQL. SQLite is for a single replica.

## Why it is light

- **It only keeps the near future in memory**: the schedules due in the next
  minute, without their messages. A million schedules due in the same minute
  take about 300 MB; those due later cost no memory until their minute comes.
- **It sends in groups**: schedules due together are loaded, published and
  written down in a few round trips, so a peak of a million charges at 9:00
  costs thousands of operations, not millions.
- **It never reads your messages**: the body is stored and copied as bytes,
  whatever its format or size (a `patch`, which merges JSON, is the only
  exception).
- **It sleeps when there is nothing to do**: it wakes up when the next
  occurrence is due or a definition arrives. Replicas sharing a store also
  check it every few seconds, for what the others changed.

## Where to go next

- [README: Broker scheduler mode](../README.md#broker-scheduler-mode):
  running it, configuration, images and systemd.
- [CONTRACT.md](CONTRACT.md): every header, action and guarantee.
- [ARCHITECTURE.md](ARCHITECTURE.md): how it is built.
