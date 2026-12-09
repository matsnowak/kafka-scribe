# 0001. Captures are JSON Lines with lossless byte encoding

Status: accepted (2026-12-09)

## Context

The point of a capture is to send the same messages again later. Kafka keys,
values and header values are arbitrary bytes, headers are an ordered list in
which keys may repeat, and a null value (tombstone) means something different
from an empty one. The prototype stored headers as a string map and offered
four value encodings, one of which parsed JSON payloads into nested objects.
Each of those loses information that a replay needs.

People also need to read and edit captures with tools they already have.

## Decision

One JSON object per line. Byte strings are written as JSON strings when they
are valid UTF-8 and as base64 with an explicit `*_encoding: "base64"` marker
otherwise. Headers are an array of `{key, value}` objects. JSON payloads stay
strings and are not parsed. There is one encoding and no option to change it.
The specification is [`docs/format.md`](../format.md).

## Consequences

- Replay reproduces the recorded bytes, header order and duplicates exactly.
- `grep`, `jq`, `wc -l`, `split`, `sort` and compression tools work unchanged.
- Reading a JSON payload needs `jq '.value | fromjson'`, one step more than a
  nested object would.
- Text captures are larger than a binary format. Pipe through `zstd` when size
  matters; kscribe reads and writes standard streams for that reason.
- Binary payloads (Avro, Protobuf) are opaque base64. Decoding them is a
  separate feature and must not change what is stored.
