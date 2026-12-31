# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `kscribe replay --timestamps shift` moves a capture in time. The first
  message in the file that has a timestamp is sent with the time the replay
  starts, and every later message keeps its recorded distance from it, whatever
  the sending speed. Messages without a timestamp, or with 0, are sent without
  one. A broker that bounds timestamps ahead of its clock refuses a fast replay
  of a long capture; see [Limits worth knowing](README.md#limits-worth-knowing).

### Changed

- `kscribe stats` shows value sizes of 1024 GiB and more in TiB, as the summary
  of `capture` already did.

### Fixed

- When the first contact with a cluster fails, "1/1 brokers are down" no longer
  hides the cause librdkafka reported before it, such as a rejected password.
- `kscribe replay --speed` no longer stalls when the first record that has a
  timestamp is stamped 0. A recorded 0 means "not set", so it is now sent
  without waiting and the timeline starts at the first real timestamp. Before,
  the next record waited for its whole epoch value divided by the speed, up to
  365 days (#51).

## [0.1.0] - 2026-12-09

First release. The prototype that lived in this repository was replaced by a
small tool built around one idea: record Kafka traffic to plain files and
replay it exactly.

### Added

- `kscribe capture`: record a topic to JSON Lines. It assigns partitions
  itself, never joins a consumer group and never commits. A capture is bounded
  by the end of the topic when it starts; `--follow` tails instead. Start and
  stop with `--from` / `--until` (ends, RFC 3339 times, epoch milliseconds,
  ages such as `15m`), limit with `--count` and `--partitions`, filter with
  `--key-regex`, `--value-regex` and `--header`. A partition that ends before
  the offset the capture planned to stop at is reported with a warning.
- Capture files are created readable by the owner only and are not
  overwritten without `--force`. A forced overwrite replaces the file and
  never writes through a symbolic link.
- `kscribe replay`: send a capture to a topic with the recorded partition and
  timestamp, through an idempotent producer. `--speed` and `--rate` pace the
  stream, `--partition key` and `--timestamps now` relax fidelity,
  `--add-header` tags records, `--dry-run` validates a file without a broker.
  The target topic is never created implicitly. A replay stops at the first
  failed delivery, and a record the broker refuses is not followed by later
  ones on its partition.
- `kscribe stats`: summarize a capture offline, as text or JSON: offset ranges
  and gaps per partition, time range, key cardinality and top keys, value
  sizes, tombstones, header usage. Control characters from the capture are
  escaped in the text report.
- Exit statuses 0, 1, 2 and 130. Ctrl-C or SIGTERM stops a capture or a replay
  in an orderly way with status 130; a second one exits at once.
- `kscribe completions <shell>` for bash, zsh, fish, PowerShell and elvish.
- Capture format v1 ([specification](docs/format.md)): one JSON object per
  message; keys, values and header values are kept byte for byte (UTF-8 as
  text, anything else as base64 with an explicit marker); headers keep their
  order and duplicates.
- Connection settings through `-b` / `KSCRIBE_BROKERS`, any librdkafka
  property with `-X name=value`, and a properties file with `-F` for
  credentials. TLS and SASL PLAIN, SCRAM and OAUTHBEARER are built in. The
  properties that the promises above rest on (`enable.auto.commit`,
  `enable.auto.offset.store`, `allow.auto.create.topics`) stay off whatever
  is passed, and a value that is overruled is reported.
- Checked against a broker with SASL and ACLs: `capture` needs Describe and
  Read on the topic and no group or cluster permission; `replay` needs Describe
  and Write on the target topic. Connection failures name their cause (a
  refused connection, a rejected password, a missing permission).
- Prebuilt binaries: static musl builds for Linux (`x86_64`, `aarch64`) and a
  macOS build for Apple silicon, each with a SHA-256 checksum.

### Removed

- The prototype: the `store` command, directory-per-message storage, and the
  flags that were parsed but not implemented.

### Known limits

See [Limits worth knowing](README.md#limits-worth-knowing) in the README:
header keys must be UTF-8, a timestamp of 0 cannot be replayed, capture reads
committed data only, and a record that times out during a replay can still be
followed by later ones. SASL is exercised end to end with PLAIN; SCRAM,
OAUTHBEARER and TLS rely on librdkafka and are not covered by the test suite.

[Unreleased]: https://github.com/matsnowak/kafka-scribe/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/matsnowak/kafka-scribe/releases/tag/v0.1.0
