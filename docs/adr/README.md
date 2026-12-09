# Architecture decision records

Short notes on decisions that shape kafka-scribe and would be expensive to
reverse. Each record states the context, the decision and what it costs.

| #    | Decision |
| ---- | -------- |
| [0001](0001-lossless-jsonl-capture-format.md) | Captures are JSON Lines with lossless byte encoding |
| [0002](0002-analysis-and-transforms-with-external-tools.md) | Analysis and transformation are left to grep and jq |
| [0003](0003-capture-without-a-consumer-group.md) | Capture assigns partitions itself and is bounded by default |
| [0004](0004-replay-defaults-favour-fidelity.md) | Replay defaults favour fidelity and refuse to create topics |
| [0005](0005-pipelines-free-of-kafka-types.md) | The pipelines do not depend on Kafka types |

To propose a change, add a new numbered file; do not rewrite an accepted
record. Mark the old one "Superseded by NNNN".
