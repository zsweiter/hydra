# HTTP gateway

`github.com/zsweiter/hydra/gateway/http` (package `httpgateway`) serves hydra
over HTTP. It is an addon: a module of its own, so a program that does not
import it carries none of it, and hydra-scheduler has it only in its `-http`
images (build tag `http`).

It serves either target:

- **An embedded queue** (`FromQueue`): its schedules, their data, groups, jobs
  and dead letters. A program can run a queue as a microservice: the gateway
  for producers, the workers in the same process (see
  [examples/gateway](../examples/gateway/main.go)).
- **hydra-scheduler** (`FromBridge`): definitions taken over HTTP instead of
  from the broker, by REST or as the CloudEvents a producer would publish, and
  written straight to the store. The scheduler publishes every occurrence on
  the broker, as always.

```go
gw, err := httpgateway.New(httpgateway.FromQueue(q), httpgateway.WithAuthenticator(auth))
http.ListenAndServe(":8080", gw)
```

`New` serves the routes of what its backend can do, its capabilities, and
`GET /v1/capabilities` lists them (and `GET /v1/openapi.json` describes them;
`GET /v1/ping` answers `pong` to anyone, so a client knows a gateway is there):

| Capability      | Routes                                      | `FromQueue` | `FromBridge`  |
| --------------- | ------------------------------------------- | :---------: | :-----------: |
| `schedules`     | define, read, pause, resume, cancel, delete |      ✔      |       ✔       |
| `schedule_data` | put, patch, rollback the data               |      ✔      |       ✔       |
| `groups`        | change and count groups, list members       | ✔ (global)  | ✔ (per queue) |
| `jobs`          | submit, delete, list jobs                   |      ✔      |               |
| `dead_letters`  | list and requeue dead letters               |      ✔      |               |
| `events`        | CloudEvents carrying recurrence attributes  |             |       ✔       |

A backend of your own implements any of the interfaces in `backend.go`
(`Schedules`, `ScheduleData`, `Groups`, `Jobs`, `DeadLetters`, `Events`).

### OpenAPI

[`gateway/http/openapi.json`](../gateway/http/openapi.json) describes every
operation in OpenAPI 3.1, tagged with the capability that serves it, with the
schemas, errors and security schemes (basic, token, signed, mutual TLS). A
gateway serves its own at `GET /v1/openapi.json`: trimmed to its capabilities
and its groups' paths, with its base path as server, behind the same
authentication as every route. `httpgateway.OpenAPI()` returns the whole
description, e.g. to generate a client in another language. A test checks that
it and the routes agree, both ways.

## Go client

`github.com/zsweiter/hydra/gateway/client` (package `client`, imported as
`hydra_client` in the examples) reaches a
scheduler through its gateway, either backend, or hydra-scheduler through the
broker. It speaks the scheduler's own language: the embedded library's methods
and the NATS SDK's types, so moving between them changes the constructor, not
the calls. It depends on `nats.go` and hydra's `contract` package.

```go
import hydra_client "github.com/zsweiter/hydra/gateway/client"

scheduler, err := hydra_client.Connect(ctx,
    hydra_client.WithNATS("nats://nats:4222"),
    hydra_client.WithGateway("https://hydra:9000"),
    hydra_client.WithCredsFile("app.creds"), // the same user on both
)
defer scheduler.Close()

r, err := scheduler.UpsertSchedule(ctx, "reminders", hydra_client.JobSchedule{
    ID:    "renewal-9",
    Rule:  hydra_client.CronRule("0 9 * * *").WithTimezone("America/Santiago"),
    Data:  []byte(`{"subscription":9}`),
    Group: "tenant-7",
})
_, err = scheduler.ChangeScheduleData(ctx, "reminders", "renewal-9",
    hydra_client.DataChange{Op: hydra_client.DataPatch, Data: []byte(`{"plan":"pro"}`)})
_, err = scheduler.PauseGroup(ctx, "reminders", "tenant-7") // "" as queue: an embedded queue's global group

for sch, err := range scheduler.AllSchedules(ctx, "reminders", hydra_client.ScheduleQuery{Group: "tenant-7"}) {
    // every page
}
```

| Embedded library (`hydra.Queue`)                             | `hydra_client.Scheduler`                              |
| ------------------------------------------------------------ | ----------------------------------------------------- |
| `UpsertSchedule`                                             | `UpsertSchedule`                                      |
| `Pause/Resume/Cancel/RemoveSchedule`                         | `Pause/Resume/Cancel/RemoveSchedule`                  |
| `ChangeScheduleData`                                         | `ChangeScheduleData`                                  |
| `Pause/Resume/Cancel/RemoveGroup`                            | `Pause/Resume/Cancel/RemoveGroup`                     |
| `GetSchedule`, `ListSchedules`, `GroupStats`, `GroupMembers` | the same, and `AllSchedules`, `AllGroupMembers`       |
|                                                              | `SendDefinition`, `SendDefinitions` (hydra-scheduler) |

A producer and a consumer written with it, over either transport:
[examples/client](../examples/client).

### NATS or HTTP: `Transport`

A hydra-scheduler takes definitions from one place only (see
[below](#hydra-scheduler-from-the-broker-or-over-http)). The client follows
it, so the same code works with either image:

| `WithTransport`           | Endpoints                         | Uses                                            |
| ------------------------- | --------------------------------- | ----------------------------------------------- |
| `TransportAuto` (default) | gateway and NATS                  | pings `GET /v1/ping`: `pong` is HTTP, else NATS |
|                           | the gateway only                  | HTTP, once it answers the ping                  |
|                           | NATS only                         | NATS                                            |
| `TransportHTTP`           | the gateway                       | HTTP, without pinging                           |
| `TransportNATS`           | NATS (`WithNATS`, `WithNATSConn`) | NATS                                            |

- **The ping** needs no credentials and answers `pong`: only a gateway does,
  so any other answer, or none, is "no gateway". A gateway that does not
  answer is pinged again every 250 ms for `WithPingWait` (3 s by default), so
  one still starting is not taken for the broker; with no gateway, that is
  what `Connect` waits before choosing NATS. It decides once, at `Connect`:
  `scheduler.Transport()` says which. Fix the transport where that wait or that
  decision does not suit you.
- **Over NATS** a change is published on `<prefix><queue>` (`WithPrefix`, the
  scheduler's `SCHEDULE_PREFIX`, `schedule.` by default) as the definition the
  gateway would build from the same call, with its event id as
  `Nats-Msg-Id`: a test checks both store the same schedule. The call
  returns when the stream stored it, so its `Result` is `EffectAccepted`:
  what the scheduler did shows in its logs and metrics. The client refuses
  first what breaks the contract (`ErrInvalid`, with its field), and a queue
  no stream captures (field `queue`).
- **What one transport takes, the other does.** The client refuses, on
  both, what only one could carry: text that is not UTF-8 (JSON would turn
  it into U+FFFD), a content type that is not a media type, an id, queue or
  group that no route can name (`.`, `..`, `/`; wildcards and empty tokens in
  a queue or group), and over NATS a value with leading or trailing
  whitespace, CR or LF (the NATS client would trim or blank it: another id).
  `FuzzTransportParity` sends any input both ways and checks they answer and
  store the same.
- **Order across schedules.** A group change applies after what was sent
  before it, on both: over HTTP a call returns once stored, and over NATS the
  scheduler holds a change of a group until the definitions published before
  it are processed (see [the contract](CONTRACT.md#groups)). A `PauseGroup`
  right after the `UpsertSchedule` of a member pauses it.
- **Reads are the gateway's:** over NATS `GetSchedule`, `ListSchedules`,
  `GroupStats`, `GroupMembers`, `Capabilities` and `OpenAPI` answer
  `ErrUnsupported` (hydra-scheduler's admin commands read the store).
- Credentials apply to both: a token, a user and password, an NKey seed or a
  `.creds` file authenticate on NATS too. `WithNATSOptions` adds TLS and other
  connection options; `WithNATSConn` uses a connection of yours, which
  `Close` leaves open. `WithSource` sets the CloudEvents source of what it
  publishes.

### NATS or HTTP: measured

`make e2e-transport` runs the same client code against the standard image
and the `-http` one, on a NATS server in Docker: what fires, the speed of each
transport, and NATS frozen (`docker pause`) for 4 s while 8 producers write.
On one machine (16 threads), 2000 upserts:

| SQLite store | NATS: calls/s | applied/s   | call p50   | HTTP: calls/s = applied/s | call p50 |
| ------------ | ------------- | ----------- | ---------- | ------------------------- | -------- |
| 1 producer   | 1700–2700     | 1700–2600   | 0.4–0.5 ms | 290–310                   | 3.1 ms   |
| 8 producers  | 7900–11000    | 7200–10300  | 0.7–0.9 ms | 950–990                   | 8.1 ms   |
| 64 producers | 13000–19000   | 10500–15000 | 3.3–4.8 ms | 3500–3700                 | 17 ms    |

With Valkey, NATS applied 1200–2400 / 4850–7750 / 6100–10800 a second and
HTTP 445–1200 / 1890–3500 / 3150–5200, over two runs. NATS is faster because the call returns when the stream stored the
change, and the scheduler stores definitions in batches as it consumes them;
over HTTP each call waits for its own write to the store, which is what makes
its answer (the effect, the revision) and its errors immediate. The
definitions sent over NATS were applied 10 to 130 ms after the last call.

With NATS frozen, calls over NATS time out (2 s) and succeed again within
50 ms of the thaw; none that succeeded was lost, and those that timed out
were stored anyway (the stream had them): a retry is harmless, every change
being idempotent. Over HTTP producers do not notice: the gateway writes the
store, and only occurrences wait for NATS.

### More

- **A scheduler client.** It schedules and reads schedules; the gateway's
  routes for plain jobs and dead letters of an embedded queue are left to HTTP.
- **Credentials as NATS:** `WithToken`, `WithBasicAuth`, `WithNKey` (a seed),
  `WithCreds` / `WithCredsFile` (a `.creds` file), `WithKeyPair`; a client
  certificate through `WithHTTPClient`. NKey and JWT users sign each request.
- **Connections kept open:** without `WithHTTPClient`, up to 64 connections
  to the gateway stay open between calls, so concurrent producers do not open
  one per call. Over TLS the client speaks HTTP/2 if the gateway offers it;
  without TLS, HTTP/1.1. The gateway also serves HTTP/2 without TLS (h2c) to
  clients that ask for it, through `WithHTTPClient`; measured, it was not
  faster than HTTP/1.1 with open connections.
- **Every change answers a `Result`:** its `Effect` (`registered`,
  `unchanged`, `paused`, `data_changed`, `group_changed`...; over NATS
  `accepted`), `Revision`, and for a group how many schedules it `Changed`.
- **Errors** the gateway answers are `*hydra_client.Error` (status, code,
  field, `RetryAfter`), matched with `errors.Is` against `ErrInvalid`,
  `ErrNotFound`, `ErrConflict`, `ErrStale`, `ErrForbidden`,
  `ErrUnavailable`... Nothing is retried for you: every change is
  idempotent, so retrying one is safe.
- `WithTrace(ctx, traceparent, tracestate)` carries a W3C trace context: the
  changes record its trace id and occurrences inherit it.

## hydra-scheduler: from the broker or over HTTP

hydra-scheduler takes definitions one way or the other, never both:

| Image                              | `GATEWAY_ADDR` | Definitions come                     | Occurrences go |
| ---------------------------------- | -------------- | ------------------------------------ | -------------- |
| `hydra-scheduler:<v>-<store>`      | refused        | from the broker (`SCHEDULE_SOURCES`) | to the broker  |
| `hydra-scheduler:<v>-<store>-http` | unset          | from the broker (`SCHEDULE_SOURCES`) | to the broker  |
| `hydra-scheduler:<v>-<store>-http` | set            | over HTTP only                       | to the broker  |

With `GATEWAY_ADDR` the scheduler creates no consumer: it connects to the
broker only to publish occurrences, and refuses to start with
`SCHEDULE_SOURCES`, `SCHEDULE_GROUP`, `SCHEDULE_START_FROM` or `NATS_SUBJECTS`
set. Without it, `GATEWAY_*` settings are refused too, so a deployment never
looks as if it took both. The image without the gateway carries none of its
code. `/readyz` then needs the broker connected and the store up, and the
consumer's metrics (`hydra_streams_down`, `hydra_consumer_*`) are left out;
`hydra_build_info` says `ingress="broker"` or `ingress="http"`. Every instance
sharing a store must take definitions the same way.

With the `-http` image and `GATEWAY_ADDR` set, a [Go client](#go-client)
given both endpoints finds the gateway at `Connect` and writes over HTTP; the
broker carries only occurrences:

```mermaid
sequenceDiagram
    autonumber
    participant App as Producer<br/>(hydra_client)
    box hydra-scheduler -http (GATEWAY_ADDR)
        participant GW as Gateway
        participant Bridge as Bridge<br/>(one write path)
        participant Agenda as Scheduler<br/>(agenda)
    end
    participant Store as Store<br/>(SQLite, Redis, PostgreSQL)
    participant NATS as NATS
    participant Worker as Your consumers

    App->>GW: GET /v1/ping (no credentials)
    GW-->>App: 200 pong: Transport() is HTTP
    App->>GW: PUT /v1/queues/reminders/schedules/renewal-9<br/>(authenticated, as on NATS)
    GW->>Bridge: the definition a producer would publish<br/>on schedule.reminders
    Bridge->>Store: validate, version, store (batched)
    Store-->>Bridge: stored, revision 1
    Bridge->>Agenda: due within the window
    Bridge-->>GW: registered
    GW-->>App: 201 {effect: registered, revision: 1}
    Note over App,GW: errors answer at once (400 with the field,<br/>403, 503 + Retry-After): the producer retries
    loop every time the rule says so
        Agenda->>Store: claim the occurrence (unique across instances)
        Agenda->>NATS: publish on reminders
        NATS->>Worker: the occurrence, with its data
    end
```

Over NATS, by contrast, the call returns once the stream stored the
definition (`EffectAccepted`), and the scheduler consumes it from there.

**Switching.** From the broker to HTTP: stop the producers that publish to
`<SCHEDULE_PREFIX>…`, wait until the `SCHEDULE_GROUP` consumer has no pending
definitions (`nats consumer info SCHEDULES hydra-scheduler`), then set
`GATEWAY_ADDR`. Definitions published afterwards stay in the stream,
unprocessed: remove the stream, or the producers' permission to publish
there. From HTTP to the broker nothing is pending, since a request is answered
once stored; a new consumer starts with definitions published from then on
(`SCHEDULE_START_FROM=all` takes those retained in the stream too, older ones
included).

### One write path

Every write to hydra-scheduler, REST or event, becomes the definition a
producer would publish on `<SCHEDULE_PREFIX><queue>` and goes through the
bridge as that message would. Validation, revisions, trace ids, groups and
the ordering of changes are the broker's. What the gateway adds:

- **A synchronous answer.** It answers once the change is stored, the moment
  a broker message would be acknowledged, with what it did: `registered` (201
  for a new schedule), `unchanged`, `paused`, `data_changed`... or why it was
  rejected, naming the attribute at fault.
- **Order.** Writes of one schedule apply in the order received, and writes
  that arrive together share one store write (`CONSUMER_WORKERS`,
  `CONSUMER_BATCH`, as when consuming). A change is versioned with the clock
  of the scheduler that received it, where a broker message has the stream's:
  instances sharing a store must keep their clocks in agreement (NTP).
- **Resilience is the caller's.** A broker keeps a definition until the
  scheduler takes it; over HTTP, a scheduler that is down or restarting fails
  the request (503 with `Retry-After`, or a connection error), and the
  producer retries. Writes are idempotent, so a retry is safe. Run several
  instances behind a load balancer on a shared store (Redis, PostgreSQL) to
  keep taking requests through a restart.

Only the definition subjects in `GATEWAY_SUBJECTS` are written to (default
`<SCHEDULE_PREFIX>>`). Keep them to what the broker's streams capture:
occurrences of a queue outside them would have nowhere to go.

## Routes

All under `/v1` (and `WithBasePath`, `GATEWAY_BASE_PATH`). Bodies and answers
are JSON. In hydra-scheduler a queue is a subject, and a schedule is named by
its `recurrenceid`.

### Schedules

| Method and path                                   | Does                                                                                                                       |
| ------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `PUT /v1/queues/{queue}/schedules/{id}`           | Creates or replaces the schedule (`replace` in hydra-scheduler)                                                            |
| `GET /v1/queues/{queue}/schedules/{id}`           | Reads it                                                                                                                   |
| `GET /v1/queues/{queue}/schedules`                | Lists them: `?status=`, `?group=`, `?limit=`, `?after=` (the `next` of the previous page). hydra-scheduler lists a group's |
| `POST /v1/queues/{queue}/schedules/{id}/pause`    | Also `/resume` and `/cancel` (kept as history)                                                                             |
| `DELETE /v1/queues/{queue}/schedules/{id}`        | Deletes it for good                                                                                                        |
| `PUT /v1/queues/{queue}/schedules/{id}/data`      | Replaces the data with the body, of its `Content-Type`                                                                     |
| `PATCH /v1/queues/{queue}/schedules/{id}/data`    | Merges a JSON Merge Patch (`application/merge-patch+json`)                                                                 |
| `POST /v1/queues/{queue}/schedules/{id}/rollback` | Restores `{"revision": n}`, by default the previous                                                                        |

An embedded queue rewrites pending jobs too with `?apply=instant` on a data
change (see `ApplyInstant`).

```json
PUT /v1/queues/reminders/schedules/renewal-9
{
  "rule": {"type": "cron", "expression": "0 9 * * *", "timezone": "America/Santiago"},
  "data": {"subscription": 9},
  "group": "tenant-7",
  "misfire": "run_once",
  "max_jobs": 12
}
```

`rule.type` is `cron`, `rrule`, `interval` (an ISO 8601 duration, `PT1H`) or
`once` (an RFC 3339 time, or a duration from now); `start`, `end` and
`timezone` are optional. `data` is any JSON value, or `data_base64` any bytes,
with `content_type`; `priority` orders occurrences and `offset` (an ISO 8601
duration, negative fires early) moves each. An embedded queue also takes
`name` and `metadata`; hydra-scheduler `type` and `source` (the occurrences'
CloudEvents attributes; by default the queue and `GATEWAY_SOURCE`), `target`
and `jitter`.

### Groups

hydra-scheduler: `/v1/queues/{queue}/groups/{group}`; an embedded queue,
whose groups are global: `/v1/groups/{group}`.

| Method and path       | Does                                                                                                        |
| --------------------- | ----------------------------------------------------------------------------------------------------------- |
| `GET {group}`         | Counts its schedules (and an embedded queue's jobs) by status                                               |
| `GET {group}/members` | Lists its schedule ids: `?status=`, `?limit=`, `?after=`                                                    |
| `POST {group}/pause`  | Also `/resume` (only what the group paused) and `/cancel`; answers `{"effect":"group_changed","changed":n}` |
| `DELETE {group}`      | Deletes its schedules                                                                                       |

### Jobs and dead letters (embedded queue)

| Method and path                                     | Does                                                                                                                                                        |
| --------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST /v1/queues/{queue}/jobs`                      | Submits a job: `data`, `run_at`, `priority`, `max_attempts`, `group`, `metadata`, `idempotency_key` (or the `Idempotency-Key` header). The gateway names it |
| `GET /v1/queues/{queue}/jobs?schedule=&group=`      | Lists a schedule's or a group's jobs: `?status=`, `?before=`, `?limit=`                                                                                     |
| `DELETE /v1/queues/{queue}/jobs/{id}`               | Deletes a pending job (409 once processing or completed)                                                                                                    |
| `GET /v1/queues/{queue}/dead-letters`               | Lists them                                                                                                                                                  |
| `POST /v1/queues/{queue}/dead-letters/{id}/requeue` | Requeues one                                                                                                                                                |

### Events (hydra-scheduler)

`POST /v1/queues/{queue}/events` takes definitions as CloudEvents over HTTP,
exactly as a producer publishes them on `<prefix><queue>` (see
[CONTRACT.md](CONTRACT.md)): binary mode (`ce-*` headers, the body is the
data), structured mode (`application/cloudevents+json`) or a batch
(`application/cloudevents-batch+json`, at most 1000), answered with one result
per event in order. Any CloudEvents SDK sends them.

```sh
curl -X POST https://hydra/v1/queues/reminders/events \
  -H 'ce-specversion: 1.0' -H 'ce-id: 7f3c' -H 'ce-source: /billing' \
  -H 'ce-type: com.acme.reminder' -H 'ce-recurrenceid: renewal-9' \
  -H 'ce-recurrencetype: cron' -H 'ce-recurrencerule: 0 9 * * *' \
  -H 'Content-Type: application/json' -d '{"subscription": 9}'
```

### Answers

| Status | When                                                                                                                      |
| ------ | ------------------------------------------------------------------------------------------------------------------------- |
| 200    | Done: `{"effect": ..., "revision": n}`                                                                                    |
| 201    | A new schedule, or a job submitted                                                                                        |
| 204    | A job deleted, a dead letter requeued                                                                                     |
| 400    | Invalid: `{"error", "code": "invalid", "field"}`, the field or CloudEvents attribute at fault                             |
| 401    | Not authenticated (the reason is logged, not answered)                                                                    |
| 403    | Not allowed: no publish permission on the subject of what was asked                                                       |
| 404    | No such schedule, job, revision or route                                                                                  |
| 409    | `conflict` (a `create` of a live schedule, an ended schedule, a job running) or `stale` (a newer change was stored first) |
| 503    | The store or the queue is unavailable: retry after `Retry-After`                                                          |

## Authentication: as NATS

Requests authenticate the way a NATS client does against nats-server, with
the same credentials and tools (`nsc`, `nk`, `.creds` files), and are allowed
by the same publish permissions. `GATEWAY_AUTH_FILE` (or `LoadAuthConfig`) is
JSON with nats-server's field names:

```json
{
	"users": [
		{
			"user": "billing",
			"password": "$2a$11$...",
			"permissions": {
				"publish": {
					"allow": ["schedule.billing.>", "$HYDRA.INFO.billing.>"]
				}
			}
		},
		{
			"nkey": "UB73THX25RDJFL4W723536OMG57CQHTFHMXTULYBSWWICIYY5I3WL67E",
			"permissions": { "publish": { "deny": ["$HYDRA.DLQ.>"] } }
		}
	],
	"default_permissions": { "publish": { "allow": ["schedule.>"] } }
}
```

| NATS                                                 | Over HTTP                                                                                                                                                                                                         |
| ---------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `token` (plain or bcrypt)                            | `Authorization: Bearer <token>`; a token carries no permissions, as in NATS                                                                                                                                       |
| `user`/`password`, `users` (plain or bcrypt)         | `Authorization: Basic`                                                                                                                                                                                            |
| `nkey` users                                         | A signed request (below) with `Hydra-Nkey: U...`                                                                                                                                                                  |
| Decentralized JWT: `operator` and `resolver_preload` | A signed request with `Hydra-JWT: <user JWT>`: the user, its account and the operator are verified as nats-server does, revocations, expiry, signing keys (scoped included), bearer tokens, `src` and time limits |
| `tls { verify_and_map }`                             | A client certificate (`GATEWAY_TLS_CLIENT_CA`) maps to a user by email, DNS name or subject                                                                                                                       |
| auth callout                                         | `httpgateway.AuthFunc`, your own function                                                                                                                                                                         |

A NATS connection signs the server's nonce; a stateless request signs itself
instead. `Hydra-Signature` is the user key's ed25519 signature (raw URL
base64, as NATS signs nonces) over

```
METHOD \n HOST \n REQUEST-URI \n Hydra-Date \n hex(sha256(body))
```

with `Hydra-Date` an RFC 3339 time within `max_skew` (default `5m`) of the
gateway's clock. In Go, `httpgateway.SignRequestCreds(req, body, creds, now)`
signs with a `.creds` file, the same one a NATS client uses, and `SignRequest`
with a key pair. A proxy must not rewrite the host or the path, and a signed
request can be replayed within the skew: every write is idempotent but a job
submit.

### Permissions

Each request needs publish permission on one subject, allow and deny with `*`
and `>` as in NATS:

| Request                                                             | Subject                                                                                                                   |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| Change a queue's schedules or (hydra-scheduler) groups, send events | `<SCHEDULE_PREFIX><queue>`: where a producer publishes them, so a NATS user may do over HTTP what it may do on the broker |
| Read them                                                           | `$HYDRA.INFO.<queue>`                                                                                                     |
| Submit, delete and list jobs                                        | `$HYDRA.JOB.<queue>`                                                                                                      |
| Dead letters                                                        | `$HYDRA.DLQ.<queue>`                                                                                                      |
| An embedded queue's groups: change, read                            | `$HYDRA.GROUP.<group>`, `$HYDRA.GROUPINFO.<group>`                                                                        |

Queue and group names in paths are therefore literal subjects: no wildcards,
whitespace or empty tokens.

## hydra-scheduler settings

| Variable                              | Purpose                                                                                                                 |
| ------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `GATEWAY_ADDR`                        | Take definitions over HTTP on this address, e.g. `:9000`, and not from the broker (off by default; `-http` images only) |
| `GATEWAY_AUTH_FILE`                   | Users, tokens, nkeys or operator (JSON, above). Required unless `GATEWAY_INSECURE=1`                                    |
| `GATEWAY_INSECURE`                    | `1`: no authentication, every permission; only behind something that authenticates                                      |
| `GATEWAY_TLS_CERT`, `GATEWAY_TLS_KEY` | Serve HTTPS (HTTP/2 or HTTP/1.1, the client's choice; without TLS, HTTP/1.1 and h2c)                                    |
| `GATEWAY_TLS_CLIENT_CA`               | Verify client certificates when given, for `verify_and_map`                                                             |
| `GATEWAY_SUBJECTS`                    | Definition subjects written to, NATS patterns (default `<SCHEDULE_PREFIX>>`)                                            |
| `GATEWAY_SOURCE`                      | CloudEvents source of definitions made from REST requests (default `/hydra/gateway`)                                    |
| `GATEWAY_BASE_PATH`                   | Serve under a path prefix                                                                                               |

`/metrics` adds `hydra_gateway_requests_total{route,code}` and
`hydra_gateway_request_seconds{route}`. On shutdown the gateway stops taking
requests first, and those under way are stored before the scheduler stops.
