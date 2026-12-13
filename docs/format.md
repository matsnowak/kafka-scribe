# Capture format, version 1

A capture is a UTF-8 text file in [JSON Lines](https://jsonlines.org) form: one
JSON object per line, one line per Kafka message, in the order the messages
were read. There is no header line and no trailer, so captures can be
concatenated, split with `split -l`, filtered with `grep` and rewritten with
`jq -c` without breaking them.

```json
{"topic":"orders","partition":0,"offset":42,"timestamp":1796824800000,"key":"customer-7","value":"{\"order\":42,\"status\":\"paid\"}","headers":[{"key":"trace-id","value":"4bf92f35"}]}
```

## Fields

| Field            | Type              | Meaning |
| ---------------- | ----------------- | ------- |
| `topic`          | string            | Topic the message was read from. |
| `partition`      | integer           | Partition the message was read from. |
| `offset`         | integer           | Offset of the message in that partition. |
| `timestamp`      | integer or `null` | Message timestamp, milliseconds since the Unix epoch. `null` when the message has none. |
| `key`            | string or `null`  | Message key. `null` is a null key; `""` is an empty key. |
| `key_encoding`   | `"base64"`        | Present only when `key` is base64. |
| `value`          | string or `null`  | Message value. `null` is a tombstone; `""` is an empty value. |
| `value_encoding` | `"base64"`        | Present only when `value` is base64. |
| `headers`        | array             | Headers in message order. Keys may repeat. |

Each header is an object with `key` (string), `value` (string or `null`) and,
only when the value is base64, `value_encoding`.

`kscribe capture` always writes the fields in the order shown.

## Bytes

Kafka keys, values and header values are byte strings. Each is written as
follows:

- Valid UTF-8 is written as a JSON string holding that text. JSON escaping is
  reversible, so the original bytes come back exactly, including control
  characters and newlines inside the value.
- Anything else is written as standard base64 (RFC 4648, with padding) and the
  sibling `*_encoding` field is set to `"base64"`.

A value that happens to be JSON is therefore a string containing JSON, not a
nested object. This is deliberate: re-serializing a parsed document would change
whitespace, key order and number formatting, and the replayed bytes would no
longer match the recorded ones. Use `jq`'s `fromjson` to look inside:

```sh
jq -r '.value | fromjson | .status' orders.jsonl
```

Avro, Protobuf and other binary payloads are captured as base64 and replayed
unchanged. kscribe does not decode them.

## Limits

The format can hold anything a key, a value or a header value can contain.
Three things it cannot hold come from Kafka's data model and the client
library, not from the encoding:

- **Header keys are text.** Kafka defines header keys as UTF-8 strings. A
  header whose key is not valid UTF-8 is left out by `capture`, with a warning
  naming the topic, partition and offset. A NUL byte inside a header key ends
  the key there.
- **Timestamp 0.** A record with `"timestamp": 0` is replayed with the current
  time, because the client library treats 0 as "not set". For the same reason
  `--speed` does not pace by it: such a record is sent without waiting, and the
  timeline starts at the first record that has a real timestamp.
- **Offsets are informational.** They record where a message was read from.
  Replay does not and cannot reproduce them.

## Reading captures

`kscribe replay` and `kscribe stats` accept more than `capture` writes, so that
edited and hand-written files work:

- Every field is optional. A missing `key` or `value` is `null`; missing
  `headers` is an empty list.
- Unknown fields are ignored. You can annotate records with `jq` and still
  replay them.
- `"utf8"` is accepted as an explicit `*_encoding`.
- Blank lines are skipped.
- A line that is not a JSON object, or whose base64 does not decode, is an
  error that names the line number.

This is the smallest record that can be replayed:

```json
{"value":"hello"}
```

## Stability

Captures written by any 0.x release remain readable by later releases. Fields
may be added; existing fields will not change meaning or be removed without a
new format version and a migration note in the changelog. Changes to this
document require an entry in [`docs/adr/`](adr/).
