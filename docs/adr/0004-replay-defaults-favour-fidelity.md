# 0004. Replay defaults favour fidelity and refuse to create topics

Status: accepted (2026-12-09)

## Context

Replaying is how a capture becomes useful: reproducing a bug, filling a staging
topic, or re-driving a consumer. A replay that silently changes partitions,
ordering or timestamps reproduces something other than what was recorded. A
replay into a misspelt topic that the broker creates on demand is worse.

## Decision

By default each record goes to the partition it was recorded from, with its
recorded timestamp. The producer is idempotent, and records are queued in file
order, so each partition receives them in capture order even across retries.
`--partition key` hands partitioning to the producer using murmur2, the Java
client's default, so records land where a JVM producer would put them.
`--timestamps now` drops the recorded timestamps.

The target topic must exist. Topic auto-creation is disabled on the producer,
after the user's own properties so that it cannot be switched back on, and
`--topic` is mandatory: the topic named in the capture is never used as an
implicit destination.

Reading stops at the first failed delivery, and the exit status is non-zero.
A record the broker refuses is not followed by later ones on the same
partition. Two things make that hold. The producer runs with librdkafka's
`enable.gapless.guarantee`, so a refused batch stops the producer; without it
an idempotent producer recovers by sending the later batches again, which
leaves a gap. And records queued but not yet delivered are dropped as soon as
the first failure is known, not when the input ends.

Amended 2026-12-09: the first version of this record relied on dropping queued
records after the read loop noticed a failure. An end-to-end test showed later
records reaching the topic after a refused one, so the gapless guarantee and
the immediate drop were added.

## Consequences

- Replaying into a topic with fewer partitions fails with a message that names
  `--partition key`, rather than rerouting silently.
- Offsets are not preserved; a broker assigns them.
- A record that timed out may have been written without the acknowledgement
  arriving. It is reported as failed, so replaying the same file again can
  duplicate it. The report gives counts, not positions; a resumable failure
  report is future work.
- A record that fails by timing out (`message.timeout.ms`) is outside
  librdkafka's gapless guarantee. Records queued behind it may already have
  been sent when the timeout is noticed. Replay looks for failures before each
  record and every 100 ms while it waits to send the next one, which narrows
  that window without closing it. Closing it would take a transactional
  producer.
- `enable.gapless.guarantee` is marked experimental in librdkafka. An
  end-to-end test replays a record that a compacted topic refuses, so an
  upgrade that changes the behaviour fails the suite. `-X
  enable.gapless.guarantee=false` turns it off.
- A recorded timestamp of 0 is replayed as the current time (librdkafka reads
  0 as unset).
- Ordering across partitions follows the file. It is not reconstructed from
  timestamps. `--speed` paces by timestamp but does not reorder.
- Replaying into the source topic is possible only by naming it.
