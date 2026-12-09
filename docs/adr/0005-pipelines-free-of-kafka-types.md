# 0005. The pipelines do not depend on Kafka types

Status: accepted (2026-12-09)

## Context

Most of what can go wrong in this tool is logic: filters, limits, pacing,
partial failure, flushing on interrupt. Testing that against a broker is slow
and timing-dependent.

## Decision

`capture` and `replay` are written against two small traits, `RecordSource`
and `RecordSink`, and use only the crate's own `Record`. Everything that
imports `rdkafka` lives in `src/kafka/`. The command-line layer in the binary
connects the two.

## Consequences

- Pipeline behaviour is covered by fast unit tests with in-memory sources and
  sinks, including pacing under a paused clock.
- Broker behaviour (offset resolution, delivery, error reporting) is covered by
  the end-to-end suite against real Kafka.
- Another source or sink, such as a file-to-file transform or a different
  client, is an implementation of one trait.
- The traits are internal. The library crate is not a supported API.
