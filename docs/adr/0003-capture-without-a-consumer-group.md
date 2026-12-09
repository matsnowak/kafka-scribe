# 0003. Capture assigns partitions itself and is bounded by default

Status: accepted (2026-12-09)

## Context

A debugging tool will be run against production topics by someone in a hurry.
The prototype subscribed with a random consumer group per run, which leaves
groups behind on the cluster, and stopped when no message had arrived for a
while, which is both slow and wrong on a quiet or a busy topic.

## Decision

`capture` assigns partitions explicitly, never joins a group and never commits
an offset. At start it resolves, per partition, a start offset and a stop
offset: the stop is the end of the partition at that moment (or the offset for
`--until`). It reads each partition up to its stop offset and exits. `--follow`
removes the stop and reads until interrupted or until `--count` is reached.

A partition is also finished when the broker reports its end before the stop
offset was seen. That happens when the tail of the range holds no readable
messages, as with transaction markers or compacted records.

## Consequences

- A capture leaves no state on the cluster and cannot trigger a rebalance.
- A capture of a live topic terminates, and two captures taken at the same
  moment contain the same offsets.
- Only read access to the topic is required, with no group ACLs.
- There is no resume: a second run starts from `--from` again. Offsets are in
  the file, so a follow-up capture can start where the last one stopped.
