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
has topic auto-creation off. If port 19092 is taken, another checkout's broker
is probably running: reuse it rather than starting a second one.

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

## 4. Smoke test of the command line

Only when `src/cli.rs` or user-visible output changed:

```bash
just demo
```

Read the output. Check that summaries are on standard error, that nothing
unexpected is printed by librdkafka, and that the wording still matches the
README. If it does not, update the README in the same change.

## 5. Report

State, in this order: which steps ran and their result, the e2e test count,
which Kafka image was used, and anything skipped. Include the failing output
verbatim for failures.

## Lessons

- zsh does not split an unquoted variable into words. Do not put a command with
  arguments in a variable (`K="docker compose exec …"; $K/foo`); use a function
  or a script, or the command hangs waiting on a program that never started.
- Bound every broker command you run by hand with `timeout`: a consumer or
  producer pointed at a missing topic waits instead of failing.
- `cargo deny check` reads a live advisory database. A dependency can fail the
  check without any change in this repository; replace it or record an
  exemption with a reason in `deny.toml`, and say which you did.
