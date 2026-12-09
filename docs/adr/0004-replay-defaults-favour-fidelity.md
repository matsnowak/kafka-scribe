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
and `--topic` is mandatory: the topic named in the capture is never used as an
implicit destination.

Reading stops at the first failed delivery. Records that are queued but not
yet delivered are purged, so that a failed record is not followed by later
ones on the same partition, and the exit status is non-zero.

## Consequences

- Replaying into a topic with fewer partitions fails with a message that names
  `--partition key`, rather than rerouting silently.
- Offsets are not preserved; a broker assigns them.
- A record that timed out may have been written without the acknowledgement
  arriving. It is reported as failed, so replaying the same file again can
  duplicate it. The report gives counts, not positions; a resumable failure
  report is future work.
- A recorded timestamp of 0 is replayed as the current time (librdkafka reads
  0 as unset).
- Ordering across partitions follows the file. It is not reconstructed from
  timestamps. `--speed` paces by timestamp but does not reorder.
- Replaying into the source topic is possible only by naming it.
