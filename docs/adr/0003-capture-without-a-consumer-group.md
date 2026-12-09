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
- librdkafka will not assign partitions without a `group.id`, so one is
  configured (`kscribe`, overridable with `-X group.id=...`). It is a label:
  the group is never joined and never receives a commit. librdkafka still
  looks up the group's coordinator. A principal without permission on the
  group gets `GROUP_AUTHORIZATION_FAILED` from that lookup, which kscribe
  ignores because reading assigned partitions does not involve the group.
- The properties this decision rests on (`enable.auto.commit`,
  `enable.auto.offset.store`, `allow.auto.create.topics`) are set after the
  user's own, so `-X` or a properties file shared with an ordinary consumer
  cannot switch them back on. A capture that named a real group with
  auto-commit enabled used to commit that group's offsets; an end-to-end test
  now reads the group's committed offset after such a capture.
  Verified against Kafka 3.9.1 and 4.1.0 with the StandardAuthorizer
  (`tests/e2e_secured.rs`): Describe and Read on the topic are the only
  permissions capture needs, a bounded capture and `--follow` both work, and
  no group appears on the cluster. The refused lookup is logged at debug
  level only.
- If retention removes the next offset during a capture, the capture fails
  (`auto.offset.reset=error`) instead of skipping ahead silently.
- The end of a partition is its last stable offset: capture reads committed
  data, and an open transaction hides what follows it.
- A partition without a leader makes a bounded capture wait. There is no
  stall timeout; the user interrupts.
- There is no resume: a second run starts from `--from` again. Offsets are in
  the file, so a follow-up capture can start where the last one stopped.
