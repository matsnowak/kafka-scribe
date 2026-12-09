# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- `kscribe capture` no longer commits offsets when the user's properties ask
  for it. With `-X group.id=<a real group> -X enable.auto.commit=true`, or the
  same in a properties file shared with a consumer, a capture overwrote that
  group's committed offsets. `enable.auto.commit`, `enable.auto.offset.store`
  and `allow.auto.create.topics` are now always off, and a value that is
  overruled is reported.
- `kscribe replay` and `kscribe capture` no longer create a missing topic when
  the user's properties set `allow.auto.create.topics=true`.
- `kscribe replay` no longer accepts a JSON array as a record. `[]` used to
  decode as a record with a null key and value, so a dry run approved it and a
  real replay sent a tombstone. A record and each of its headers must be a
  JSON object, as the format says.
- `kscribe replay -` exits when it is interrupted while its input is idle.
  Before, it printed its summary and then stayed alive until the input closed.
- `kscribe replay` notices a failed delivery while it waits for the next line
  of a piped input, instead of when that line arrives.
- An undecodable line is reported once; the reason was printed twice.
- `kscribe capture` no longer prints the client library's "reached end of
  partition" warning when a topic ends with a transaction marker.
- `kscribe capture`: a bounded capture now warns when a partition ends before
  the offset it planned to stop at (a stale high watermark after a leader
  change, a truncated log). The warning names the partition, the offset
  reached, the planned stop and how many offsets were not read. Before, the
  capture left those offsets out without a word. The exit status is unchanged.
- `kscribe replay`: a record the broker refuses is no longer followed by later
  records on the same partition. The producer now runs with librdkafka's
  gapless guarantee and drops queued records as soon as the first failure is
  known. Before, a replay whose input was already queued delivered the records
  after the refused one and left a gap. A paced replay (`--speed`, `--rate`)
  now notices a failure while it waits instead of at the next record.
- `kscribe capture` and `kscribe replay`: a second Ctrl-C (or SIGTERM) now
  ends the process at once with status 130 and a line on standard error.
  Before, only the first signal was handled, so a capture stuck writing to a
  pipe nobody reads could be stopped only with SIGKILL.

### Security

- `kscribe stats`: control characters in keys, header names and topic names
  are printed as escapes (`\u{1b}`) in the text report. Before, a message key
  holding terminal escape sequences was written to the terminal as is. The
  `--json` report was not affected.
- `kscribe capture -o PATH --force` no longer writes through a symbolic link.
  Before, a link at PATH had its target truncated and its mode changed. Now a
  forced overwrite replaces the file (or the link) with a new file that has
  mode 0600, so other hard links to the old file keep the old content. A
  special file such as `/dev/null` or a FIFO is opened as it is and keeps its
  mode.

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
  `--key-regex`, `--value-regex` and `--header`.
- `kscribe replay`: send a capture to a topic with the recorded partition and
  timestamp, through an idempotent producer. `--speed` and `--rate` pace the
  stream, `--partition key` and `--timestamps now` relax fidelity,
  `--add-header` tags records, `--dry-run` validates a file without a broker.
  The target topic is never created implicitly.
- `kscribe stats`: summarize a capture offline, as text or JSON: offset ranges
  and gaps per partition, time range, key cardinality and top keys, value
  sizes, tombstones, header usage.
- `kscribe completions <shell>` for bash, zsh, fish, PowerShell and elvish.
- Capture format v1 ([specification](docs/format.md)): one JSON object per
  message; keys, values and header values are kept byte for byte (UTF-8 as
  text, anything else as base64 with an explicit marker); headers keep their
  order and duplicates.
- Connection settings through `-b` / `KSCRIBE_BROKERS`, any librdkafka
  property with `-X name=value`, and a properties file with `-F` for
  credentials. TLS and SASL PLAIN, SCRAM and OAUTHBEARER are built in.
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
header keys must be UTF-8, a timestamp of 0 cannot be replayed, and capture
reads committed data only. SASL is exercised end to end with PLAIN; SCRAM,
OAUTHBEARER and TLS rely on librdkafka and are not covered by the test suite.

[Unreleased]: https://github.com/matsnowak/kafka-scribe/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/matsnowak/kafka-scribe/releases/tag/v0.1.0
