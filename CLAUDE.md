# CLAUDE.md

Guidance for AI coding agents working in this repository. `AGENTS.md` points here.

## What this is

`kscribe` records Kafka messages to JSON Lines files and replays them with keys,
values, headers, partitions and timestamps intact. Three commands: `capture`,
`replay`, `stats` (plus `completions`). The capture format and the CLI are the
product; the library crate is internal.

Read before changing behaviour: `docs/format.md` (the format contract) and
`docs/adr/` (why things are the way they are).

## Commands

```bash
just check        # fmt --check, clippy -D warnings, unit tests; no broker needed
just kafka-up     # single-node Kafka on localhost:19092 (docker compose)
just e2e          # end-to-end tests against that broker
just kafka-secured-up && just e2e-secured   # SASL + ACL broker on localhost:19093
just deny         # cargo-deny: advisories, licenses, sources
just hooks        # once per clone: fmt, clippy, tests and docs before a commit that touches code
just demo         # fills a topic, captures, summarizes, replays
```

Without `just`, the recipes are one-liners in `justfile`. In a Claude Code cloud
session `scripts/cloud-setup.sh` installs `just`; Docker is preinstalled there,
so `just kafka-up && just e2e` works.

The first build compiles librdkafka and OpenSSL from source (cmake, a C/C++
toolchain, perl, make) and takes a few minutes.

## Layout

- `src/record.rs`: `Record` and its lossless JSON Lines encoding.
- `src/capture.rs`, `src/replay.rs`: the pipelines, written against
  `RecordSource` / `RecordSink`. They must not import `rdkafka`.
- `src/kafka/`: the only code that imports `rdkafka` (`source.rs`, `sink.rs`).
- `src/stats.rs`: offline summary of a capture.
- `src/human.rs`: counts and byte sizes formatted for people.
- `src/position.rs`, `src/filter.rs`: `--from`/`--until` grammar, capture filters.
- `src/cli.rs`, `src/main.rs`: argument parsing, I/O, exit codes (binary only).
- `tests/e2e.rs`: `#[ignore]`d tests that drive the binary against real Kafka.
- `tests/e2e_secured.rs`: the same against a broker with SASL/PLAIN and ACLs
  (`docker-compose.secured.yml`); run it when `src/kafka/` changes.
- `tests/architecture.rs`: keeps `rdkafka` imports inside `src/kafka/`.

## Rules that are easy to break

- Standard output carries capture data. Everything for humans goes to standard
  error, through `Reporter` in `src/cli.rs`.
- The capture format is a compatibility promise. Do not add an encoding option,
  reorder fields or parse payloads. A format change needs an ADR and a note in
  `CHANGELOG.md`.
- `capture` must never join a consumer group or commit offsets (ADR 0003).
- `replay` must never create a topic or pick a destination implicitly (ADR 0004).
- No `unwrap`/`expect` outside tests, no `unsafe` (both enforced by lints).
- A behaviour change needs a unit test in the pipeline module or an e2e test,
  and an entry under `## [Unreleased]` in `CHANGELOG.md`.
- Do not add a dependency for something the standard library or an existing
  dependency does. `just deny` must stay green.

## Workflow

- Conventional Commits. One topic per pull request.
- Before opening a pull request run the `verify` skill (`.claude/skills/verify`).
- To cut a release follow the `release` skill (`.claude/skills/release`).
- To take an issue from the tracker to a reviewed local branch, the maintainer
  runs `/next-task <issue>` (`.claude/skills/next-task`). It delegates planning,
  test-first, review and debugging to the compound-engineering and superpowers
  plugins when the session has them, and works without them.
- `just hooks` turns on the pre-commit hook in `.githooks/`; never bypass it
  with `--no-verify`.
- After each run of a skill, if a step was wrong, missing or wasteful, fix the
  skill in the same pull request and add a line to its "Lessons" section.
