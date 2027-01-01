---
name: verify
description: Run kafka-scribe's full pre-merge verification (format, lint, unit tests, dependency policy, end-to-end tests against a real Kafka broker, and a CLI smoke test) and report what passed, what failed and what was not run. Use before opening or updating a pull request, after touching src/kafka/, src/capture.rs, src/replay.rs or src/cli.rs, or when asked whether a change works.
---

# Verify a change

Run the steps in order and stop at the first failure. Report each step as
passed, failed (with the failing output) or not run (with the reason). Never
report a step you did not run as passed.

## 1. Static checks and unit tests

```bash
just check
just deny
```

`just check` needs no broker. If `just` is missing, run the commands from
`justfile` directly.

## 2. Broker

```bash
just kafka-up
```

This waits for the health check. The broker listens on `localhost:19092` and
allows topic auto-creation, like a stock broker, so that a test which checks
kscribe creates no topic cannot pass because the broker refused. If port
19092 is taken, another checkout's broker is probably running: reuse it rather
than starting a second one.

Do not run `just kafka-down` if you did not start the broker in this session.

## 3. End-to-end tests

```bash
just e2e
```

Every test creates its own `e2e-…` topics, so the suite can run repeatedly and
alongside other work on the same broker. A failure here is a behaviour bug
until proven otherwise: read the assertion, reproduce it with the binary, and
fix the code, not the test.

To test another broker version:

```bash
just kafka-down
KAFKA_IMAGE=apache/kafka:4.1.0 just kafka-up
just e2e
```

To check secured clusters (SASL and ACLs) after touching `src/kafka/` or the
Secured clusters docs, run the second broker beside the first. It listens on
`localhost:19093` and needs `docker` for `kafka-acls.sh`:

```bash
just kafka-secured-up
just e2e-secured
just kafka-secured-down
```

## 4. Smoke test of the command line

Only when `src/cli.rs` or user-visible output changed:

```bash
just demo
```

Read the output. Check that summaries are on standard error, that nothing
unexpected is printed by librdkafka, and that the wording still matches the
README. If it does not, update the README in the same change.

## 5. Hostile input (when `src/kafka/source.rs` or `src/record.rs` changed)

The end-to-end suite produces with the Rust client, which cannot create some
messages a broker will happily store. Check these by hand with `kcat`
(`kafkacat` on older systems) when the reading path changed:

```bash
# A header key that is not UTF-8: capture must warn and continue, not panic.
printf 'v\n' | timeout 30 kcat -P -b localhost:19092 -t <topic> -H "$(printf 'bad\377key=x')"
timeout 30 kscribe capture <topic> -b localhost:19092 | tail -n 1
```

Expected: a warning naming the topic, partition and offset on standard error,
the record on standard output without that header, exit status 0.

## 6. Report

State, in this order: which steps ran and their result, the e2e test count,
which Kafka image was used, and anything skipped. Include the failing output
verbatim for failures.

## Lessons

- zsh does not split an unquoted variable into words. Do not put a command with
  arguments in a variable (`K="docker compose exec …"; $K/foo`); use a function
  or a script, or the command hangs waiting on a program that never started.
- Bound every broker command you run by hand with `timeout`: a consumer or
  producer pointed at a missing topic waits instead of failing.
- A topic that was just created can answer offset queries with
  `NotLeaderForPartition` for a moment. The tool retries; test helpers that
  query offsets directly must retry too, or the suite flakes about one run in
  five.
- The same goes for a broker that just started: listing consumer groups fails
  with `CoordinatorLoadInProgress` for the first seconds. CI starts a fresh
  broker for every run, so a helper that is fine locally can fail there. Any
  test helper that talks to the broker directly retries until a deadline.
- Green tests were not enough on the first run of this skill: an independent
  review found a panic on a non-UTF-8 header key, unflushed output after a
  source error and a wrong exit status, none of which the suite could see.
  For changes to the reading or delivery paths, ask a fresh reviewer agent to
  attack the diff (give it the code and the broker, not your conclusions)
  before merging.
- `assign()` in librdkafka needs a `group.id`; removing it fails every capture
  with "Unknown group". Do not retry that simplification.
- `cargo deny check` reads a live advisory database. A dependency can fail the
  check without any change in this repository; replace it or record an
  exemption with a reason in `deny.toml`, and say which you did.
- Secured broker facts (verified on Kafka 3.9.1 and 4.1.0): capture needs only
  Describe and Read on the topic, replay only Describe and Write; neither needs
  a group ACL or `IdempotentWrite`. The group coordinator lookup fails with
  `GroupAuthorizationFailed` and must stay a debug-level message. rdkafka 0.39
  cannot create ACLs, so tests run `kafka-acls.sh` in the container through the
  unauthenticated in-container listener (principal `ANONYMOUS`, a super user in
  the test broker). A refused idempotent producer fails its records with
  "Purged in queue"; the real cause is `fatal_error()`. A wrong password
  reports "cannot reach the cluster ... BrokerTransportFailure" after a warning
  that carries the authentication reason.
- A unit test against an in-memory sink cannot show what the producer does
  with records that are already queued. The replay ordering guarantee was
  wrong while every test passed; it took an
  end-to-end test with a record a compacted topic refuses to see it. When a
  change touches delivery or ordering, add or run an e2e test that makes the
  broker refuse something.
- A check can pass for the wrong reason. The "never creates a topic" test ran
  on a broker that refused auto-creation, and the architecture check matched
  only `rdkafka::`. For a test that guards a promise, break the promise once
  by hand (an `-X` override, a one-line edit) and see the test fail.
- A test that something did not happen must look in the right place and wait.
  "No topic was created" checked once, right after the command, passed while
  the broker was still creating the topic; "no consumer group" listed groups,
  which did not show a group that only holds committed offsets. Check the
  effect itself (the committed offset, the topic a few seconds later), and
  run the test once against code that breaks the promise.
- Run the e2e suite at least once against a broker that has just started.
  Every helper that talks to a group coordinator (listing groups, reading
  committed offsets) fails for the first seconds with `NotCoordinator` or
  `CoordinatorLoadInProgress` and must retry; a warmed-up broker hides that.
- Records stamped with a fixed old time expire on arrival under a broker's
  default 7-day retention, and the broker deletes them at its next check
  (about 30 s after it starts, then every 5 minutes). The suite then failed
  now and then with a correct capture of 0 records. A test helper that
  creates a topic sets `retention.ms=-1`, unless the topic is only compacted,
  which has no time retention. To see such a failure on purpose, start the
  broker with `KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS=1000` and
  `KAFKA_LOG_INITIAL_TASK_DELAY_MS=1000`, and look for `due to log retention
  time` in its log.
- `kafka-acls.sh` returns before the broker enforces the ACL. An idle broker
  hides it, because the tool takes longer to exit than the broker to catch up;
  a broker busy creating topics was up to 1.3 s late, and the secured suite
  failed with `TopicAuthorizationFailed`. A helper that changes the cluster
  waits until a client signed in as the affected user sees the effect. To see
  such a failure on purpose, create a 100-partition topic every half second on
  the same broker while the suite runs.
