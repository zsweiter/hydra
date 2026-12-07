# Hydra adversarial test suite (`tests/fuzz`)

A centralised hostile test suite for Hydra: **fuzzing**, **stress**,
**edge cases** and **security** (exploit attempts). It lives outside every
package on purpose: it attacks Hydra the way a malicious producer would,
controlling every byte of every attribute, rule, subject, target and body.

It is its own module (`github.com/zsweiter/hydra/tests/fuzz`) with a
`replace` to the root module, registered in `go.work`.

## How to run

```bash
cd tests/fuzz

# Whole suite (scenarios + fuzzer seed corpora), ~6s
go test -count=1 .

# One fuzzer, 60 seconds
go test -fuzz FuzzBridgeHandle -fuzztime 60s -run '^$' .

# Every fuzzer, one minute each
for fz in $(grep -oP '^func \KFuzz\w+' *_test.go); do
  go test -fuzz "$fz" -fuzztime 60s -run '^$' .
done
```

Crashers the fuzzing finds are saved in `testdata/fuzz/` and run on every
`go test`, so any regression stays pinned.

## Threat model

A producer (or an attacker with broker access) controls:

- **Definition attributes** (`recurrence*`): action, id, type, rule,
  timezone, offset, jitter, count, priority, **target**.
- **The subject** the definition is published on (under the definitions
  prefix).
- **The body** (arbitrary data; Hydra republishes it byte for byte).
- **Extra headers** (`ce-*`), stored as a template and repeated on every
  occurrence.

Attack goals: hang the scheduler (DoS), corrupt persisted state, publish
occurrences where they do not belong (loops, shadowing), and run something
that should never run (RCE).

## Coverage

| File                      | Attack surface                           | Tests                                                                                                                                                                                                                                                                                                                                                                                                    |
| ------------------------- | ---------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `contract_fuzz_test.go`   | The wire contract parser                 | `FuzzParseDefinition` (roundtrip + actions), `FuzzParseOccurrence`, `FuzzParseDuration` (overflow/sign), `FuzzBindingAttribute` (prefix confusion)                                                                                                                                                                                                                                                       |
| `parsers_fuzz_test.go`    | Cron and RRULE (the main DoS vector)     | `FuzzCronParse`, `FuzzRRuleParse` (iteration bombs: `SECONDLY;UNTIL=9999`, impossible dates, giant `COUNT`s), `FuzzRRuleNextRepeated` (hidden state)                                                                                                                                                                                                                                                     |
| `domain_fuzz_test.go`     | ULIDs, shards, rules                     | `FuzzIDRoundTrip`, `FuzzIDScan` (SQL injection via the scanner), `FuzzScheduleRuleValidate`, `FuzzScheduleShards`                                                                                                                                                                                                                                                                                        |
| `bridge_fuzz_test.go`     | The whole definition→occurrence pipeline | `FuzzBridgeHandle` (arbitrary subject/action/id/rule/target + no-loop), `TestTargetCannotLoopBack`, `TestTargetWildcardPoison` (F-2), `TestScheduleKeyInjective` (F-1), `TestOccurrenceHeadersFixedNames`                                                                                                                                                                                                |
| `mergepatch_fuzz_test.go` | JSON Merge Patch (RFC 7386)              | `FuzzMergePatch` (RFC idempotence), `TestPatchBomb` (20k nesting, 1M-key objects, number bombs)                                                                                                                                                                                                                                                                                                          |
| `data_rules_test.go`      | Data rules and bounds                    | `TestBodyUntouched` (opaque body, byte for byte: NULs, non-UTF8; on create and put), `TestPatchBodyMustBeJSON` (patch needs JSON; `null`/scalar = full RFC replacement), `TestMaxDataBound` (1 MiB default passes, +1 byte → `Discard` with an error naming `MAX_DATA`, nothing stored; custom limits honoured), `TestHistoryRevisionsCap` (3-revision cap, rollback to a purged revision fails cleanly) |
| `stress_test.go`          | Stress with adversarial data             | `TestStressAdversarialFlood` (8 goroutines × 250 mixed messages + canary), `TestStressHugePayloads` (2 MiB bodies, 64 KiB attrs), `TestStressScheduleExplosion` (2000 schedules in one batch)                                                                                                                                                                                                            |
| `security_test.go`        | Classic exploits                         | `TestPayloadsNeverEvaluated` (16 RCE/SQLi/path-traversal payloads republished byte for byte), `TestPayloadsAsPatches`, `TestNoOsExecImports` (anti-RCE guard: an import sweep), `TestHeaderTemplateBombs`, `TestCreateConflictCannotShadow`                                                                                                                                                              |

### Key invariants

1. **Nothing hangs**: `Handle`, `Parse` and `Next` run under a watchdog; an
   input that exceeds its budget is a critical bug (the broker may
   redeliver it forever).
2. **Nothing loops**: an occurrence is never published under the
   definitions prefix (`schedule.`), or it would be consumed back as a
   definition.
3. **Invalid is discarded, never half applied**: a contract error yields
   `Discard` (JetStream Term), never corrupted state.
4. **Data is inert and opaque**: every body but a `patch`'s is stored and
   republished byte for byte without being read — protobuf, Avro, JSON,
   anything. No shell, template or SQL payload is ever evaluated
   (`TestBodyUntouched`, `TestPayloadsNeverEvaluated`). `patch` is the one
   action that reads data: it needs JSON in its body and in the stored
   data (`TestPatchBodyMustBeJSON`), and no body exceeds `MAX_DATA`
   (`TestMaxDataBound`).
5. **History is bounded**: with `HISTORY_REVISIONS` (default 3) only the
   newest archived revisions of each schedule remain, and a rollback to a
   purged revision fails cleanly (`TestHistoryRevisionsCap`).
6. **Contract roundtrip**: every accepted definition re-encodes and
   re-parses equal (otherwise it would corrupt persisted state on every
   replay).

## Findings

All fixed in the same iteration; the tests that found them stayed as hard
assertions (no skips) to pin the regression:

- ~~**F-1 — `bridge.ScheduleKey` collision**~~ **Fixed.**
  `ScheduleKey` joins `subject + "|" + id` and trimmed the id: the pairs
  `("a|b","c")` and `("a","b|c")` collided, and the trim made `id` and
  `" id "` collide (one producer shadowed another's schedule).
  Fix: `contract.ParseDefinition` rejects ids with `|` or surrounding
  whitespace (as it already did with `#`), and the bridge discards
  subjects with `|`. Tests: `TestScheduleKeyInjective`,
  `TestIDWithPipeRejected`.

- ~~**F-2 — Invalid targets create poison schedules**~~ **Fixed.**
  `recurrencetarget` was not validated as a publishable subject: wildcards
  (`*`, `>`, even embedded), spaces and empty tokens (`a..b`) passed, the
  failure landed at publish time, and the schedule retried forever without
  advancing. Fix: `bridge.checkTarget` discards the definition with a
  clear error (JetStream has no stream for a literal wildcard subject, so
  a publish on one would fail forever). Tests: `TestTargetWildcardPoison`
  (now requires `Discard` and that nothing reaches the publisher);
  `TestTargetCannotLoopBack` still stands.

- ~~**F-3 — Broken `domain.ID` roundtrip**~~ **Fixed.**
  `String()`/`MarshalJSON`/`Value()` emit 32-char hex, but
  `Parse`/`Scan`/`UnmarshalJSON` only accepted the 26-char canonical form
  (`ulid.Parse("…32 hex…") → "bad data size"`). Fix: `domain.parseAny`
  accepts both forms (canonical and hex) in `Parse`, `FromString`, `Scan`
  and `UnmarshalJSON`, keeping the persisted format (hex) so existing data
  keeps working. Test: `FuzzIDRoundTrip` no longer skips.

### Observations (no action required)

- Crons that never match (`0 0 30 2 *`) return the zero time as "never
  fires again"; the fuzzers accept that as valid semantics (regression
  corpus in `testdata/fuzz/FuzzCronParse/`).
- `mergepatch` is bounded by `encoding/json`'s depth (10000) and digit
  limits; JSON bombs end in an error, not a crash or a hang.
- There is no `os/exec` in the core (only `syscall` for signals in the
  examples, and `NOTIFY_SOCKET`); `TestNoOsExecImports` fails if dynamic
  command execution is ever introduced.

## CI integration

```bash
# fast: seed corpora + scenarios (~6s)
go test -count=1 ./tests/fuzz/

# nightly: real fuzzing, minutes per fuzzer
go test -fuzz FuzzRRuleParse    -fuzztime 5m -run '^$' ./tests/fuzz/
go test -fuzz FuzzBridgeHandle  -fuzztime 5m -run '^$' ./tests/fuzz/
go test -fuzz FuzzParseDefinition -fuzztime 5m -run '^$' ./tests/fuzz/
```

Commit any crasher that shows up in `testdata/fuzz/` together with the fix.

## How to extend

- New parsed surface (a new contract header, a new rule format): add
  hostile seeds to the matching fuzzer and a roundtrip invariant.
- New store: queries must be 100% parameterised; add a
  `TestIDInjectionCannotCorrupt`-style test against the real store.
- The F-1..F-3 fixes live in `contract/contract.go` (the id charset),
  `bridge/handle.go` (subjects with `|`, `checkTarget`) and
  `domain/id.go` (`parseAny`).
