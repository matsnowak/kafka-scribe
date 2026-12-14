# kafka-scribe

[![CI](https://github.com/matsnowak/kafka-scribe/actions/workflows/ci.yml/badge.svg)](https://github.com/matsnowak/kafka-scribe/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Record Kafka traffic to plain files. Replay it anywhere, exactly.

`kscribe` captures messages from a topic into [JSON Lines](https://jsonlines.org):
one message per line, with its key, value, headers, partition, offset and
timestamp. You inspect and edit the file with `grep` and `jq`, and replay it to
any topic on any cluster. Keys, values and headers come out byte for byte as
they went in.

<p align="center">
  <img src="https://raw.githubusercontent.com/matsnowak/kafka-scribe/master/docs/demo.svg" width="810"
       alt="Terminal session: kscribe captures 200 messages from the orders topic, kscribe stats summarizes the file, and the failed orders selected with jq are replayed into orders-staging.">
</p>

Each line of a capture is one message:

```json
{"topic":"orders","partition":0,"offset":0,"timestamp":1796810746766,"key":"customer-1","value":"{\"order\":1,\"status\":\"paid\",\"total\":7}","headers":[]}
```

## Why

Reproducing a production bug usually starts with "I need those exact messages
in staging". General-purpose Kafka CLIs are good at looking at a topic; getting
the messages back out with the same keys, headers, partitions and timestamps
is where scripts start to appear. kscribe is that script, written once:

- **Lossless.** Binary payloads, null and empty values, duplicate headers and
  header order all survive the round trip. [Format specification](docs/format.md).
- **Safe to point at production.** Capture never joins a consumer group and
  never commits an offset, so it leaves nothing behind on the cluster and
  cannot disturb the topic's consumers.
- **Bounded.** A capture reads up to the end of the topic as it was when the
  command started, then exits. It does not wait for an idle timeout to decide
  it is done.
- **Faithful replay.** Same partition, same timestamp, same order per
  partition, with an idempotent producer. Optionally at the original pace, or
  ten times faster.
- **Composable.** Captures go to standard output and replays read standard
  input, so `jq`, `grep`, `zstd` and `ssh` fit in between.

## Install

Prebuilt binaries for Linux (x86_64, aarch64) and macOS (Apple silicon) are
attached to each [release](https://github.com/matsnowak/kafka-scribe/releases).
The Linux binaries are static (musl) and run on any distribution.

From source, with a Rust toolchain, cmake, a C/C++ compiler, perl and make:

```sh
cargo install --git https://github.com/matsnowak/kafka-scribe --locked
```

The build compiles librdkafka and OpenSSL and links them statically, so the
binary has no runtime dependencies. It takes a few minutes. Windows is not
supported yet.

Shell completions: `kscribe completions bash|zsh|fish|powershell|elvish`.

## Try it in two minutes

The repository ships a single-node Kafka and a demo script:

```sh
git clone https://github.com/matsnowak/kafka-scribe && cd kafka-scribe
docker compose up -d --wait      # broker on localhost:19092
scripts/demo.sh                  # fills a topic, captures, summarizes, replays
docker compose down -v
```

## Usage

Set the brokers once, or pass `-b` to each command:

```sh
export KSCRIBE_BROKERS=kafka-1:9092,kafka-2:9092
```

### Capture

```sh
# Everything in the topic right now
kscribe capture orders -o orders.jsonl

# The last 15 minutes of one customer
kscribe capture orders --from 15m --key-regex '^customer-42$' -o c42.jsonl

# An incident window, two partitions only
kscribe capture orders --from 2026-12-09T14:00:00Z --until 2026-12-09T14:05:00Z -p 0,3

# Tail new messages until Ctrl-C
kscribe capture orders --follow | jq -r '.value | fromjson | .status'
```

| Option | Meaning |
| ------ | ------- |
| `-o, --output PATH` | File to write. Standard output when omitted. The file gets mode `0600`; an existing file is kept unless `--force`. |
| `--from POSITION` | Where to start: `beginning` (default), `end`, an RFC 3339 time, epoch milliseconds (13 digits; epoch seconds are refused), or an age such as `15m` or `2h 30m`. |
| `--until POSITION` | Where to stop, same grammar. Default `end`: the end of the topic when the command starts. |
| `-f, --follow` | Keep reading new messages until interrupted. Starts from `end` unless `--from` is given. |
| `-n, --count N` | Stop after N messages. |
| `-p, --partitions N,N` | Read only these partitions. |
| `-k, --key-regex`, `--value-regex` | Keep messages whose key or value matches. Patterns run on raw bytes. |
| `--header NAME=VALUE` | Keep messages carrying this header. Repeatable. |

### Replay

```sh
# Exactly as recorded, into another cluster
kscribe replay orders.jsonl -b staging:9092 --topic orders

# At ten times the original pace
kscribe replay orders.jsonl --topic orders --speed 10

# Edit on the way in
jq -c 'select(.key == "customer-42") | .value |= (fromjson | .status = "retry" | tojson)' orders.jsonl \
  | kscribe replay - --topic orders --timestamps now --add-header replayed-by=kscribe

# Validate a file without contacting a broker
kscribe replay orders.jsonl --topic orders --dry-run
```

| Option | Meaning |
| ------ | ------- |
| `-t, --topic TOPIC` | Destination. Required, and it must exist: kscribe never creates topics. |
| `--partition original\|key` | `original` (default) sends each message to the partition it was recorded from. `key` partitions by key with murmur2, as a Java producer would. |
| `--timestamps original\|now\|shift` | Keep the recorded timestamps (default), use the time of sending, or move the whole capture in time: the first message in the file with a timestamp gets the time the replay starts and every later one keeps its recorded distance from it, whatever the sending speed, so a message recorded earlier than the first one is stamped before the start. Add `--speed 1` to make the new timestamps follow the clock. |
| `--speed FACTOR` | Keep the recorded spacing between messages, sped up by this factor. `1` is real time. |
| `--rate N` | Send N messages per second. |
| `--add-header NAME=VALUE` | Append a header to every message. Repeatable. |
| `-n, --count N` | Stop after N messages. |
| `--dry-run` | Parse and validate, send nothing. |

Without `--speed` or `--rate`, replay runs as fast as the cluster accepts.

If a delivery fails, replay stops reading, drops the records it has not
delivered yet, and exits with status 1 and the delivered and failed counts.
A record whose acknowledgement was lost may still have been written, so look
at the target before running the same file again.

### Exit status

| Status | Meaning |
| ------ | ------- |
| 0 | Done. Also `capture --follow` ended by Ctrl-C, which is how it is meant to end. |
| 1 | Failed: unreachable cluster, missing topic, unreadable capture, failed delivery. |
| 2 | Invalid command line. |
| 130 | Interrupted before finishing: a bounded capture or a replay stopped by Ctrl-C or SIGTERM. |

### Stats

```sh
kscribe stats orders.jsonl          # text
kscribe stats orders.jsonl --json   # for scripts
```

Counts, time range, offset range and gaps per partition, key cardinality and
the most frequent keys, value sizes, tombstones, and header usage. It reads the
file only and needs no broker.

### Secured clusters

Any [librdkafka property](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
can be set with `-X name=value` or in a properties file. Keep credentials in
the file, not on the command line:

```properties
# prod.properties (chmod 600)
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.username=debugger
sasl.password=...
```

```sh
kscribe capture orders -b broker:9093 -F prod.properties -o orders.jsonl
```

TLS and SASL PLAIN, SCRAM and OAUTHBEARER are built in. Kerberos (GSSAPI) is
not. The test suite exercises SASL/PLAIN with ACLs end to end; the other
mechanisms and TLS rely on librdkafka.

ACLs: `capture` needs Describe and Read on the topic; `replay` needs Describe
and Write on the target topic. Neither needs a group or cluster permission.

## Recipes

```sh
# Which statuses appear, and how often?
jq -r '.value | fromjson | .status' orders.jsonl | sort | uniq -c

# Messages with a given header value
jq -c 'select(any(.headers[]; .key == "tenant" and .value == "acme"))' orders.jsonl

# Human-readable timestamps
jq -r '[(.timestamp / 1000 | todate), .key] | @tsv' orders.jsonl

# Query with SQL
duckdb -c "select key, count(*) from read_json_auto('orders.jsonl') group by 1 order by 2 desc"

# Copy a slice between clusters without a file
kscribe capture orders -b prod:9092 --from 1h | kscribe replay - -b staging:9092 --topic orders

# Keep captures small
kscribe capture orders | zstd > orders.jsonl.zst
zstd -dc orders.jsonl.zst | kscribe replay - --topic orders
```

## What is and is not preserved

| Preserved on replay | Not preserved |
| ------------------- | ------------- |
| Key and value bytes, including null versus empty | Offsets (the broker assigns new ones) |
| Header order, duplicate keys, null and binary header values | Transaction boundaries and producer ids |
| Partition (with `--partition original`) | Ordering across partitions (order within a partition is kept) |
| Timestamp (with `--timestamps original`) | Broker-side timestamps on topics configured for `LogAppendTime` |

kscribe does not decode Avro or Protobuf. Such payloads are stored as base64
and replayed unchanged, which is what a faithful replay needs.

## Limits worth knowing

- **Header keys must be UTF-8.** Kafka defines them as strings and its own
  clients enforce that. A header whose key is not valid UTF-8 is left out of
  the capture with a warning that names the message. A NUL byte inside a
  header key cuts the key short. Header values have no such limit.
- **A timestamp of exactly 0 cannot be replayed.** The client library reads 0
  as "use the current time". `--timestamps shift` and `--speed` read a recorded
  0 as no timestamp as well: `shift` never lets it decide where the shifted
  capture starts, and `--speed` sends it without waiting and never starts the
  timeline from it.
- **Transactions.** Capture reads committed data only, and "the end of the
  topic" is the last stable offset. While a transaction is open, records after
  its first offset are not captured. `-X isolation.level=read_uncommitted`
  reads past it.
- **Old timestamps and retention.** Records replayed with timestamps older
  than the target topic's `retention.ms` can be deleted by the broker shortly
  after they arrive. Use `--timestamps now` for such topics, or
  `--timestamps shift` to keep the spacing between messages. `shift` stamps
  messages up to the length of the capture ahead of the clock unless you also
  pass `--speed 1`, so they outlive `retention.ms` by that margin. A broker may
  also refuse stamps that far ahead: Kafka 4.x allows one hour by default
  (`message.timestamp.after.max.ms`, unbounded in 3.9), and a replay that hits
  the bound stops with `Invalid timestamp`; the batch holding the refused
  message is refused whole. Pass `--speed 1`, use `--timestamps now`, or raise
  the topic's setting. Every `shift` run starts a new timeline, so replaying
  one file twice stamps the copies differently.
- **A failed delivery stops the replay.** A record the broker refuses is not
  followed by later ones on its partition. A record that times out can be:
  records queued behind it may already be on their way when the timeout is
  noticed.
- **A few properties cannot be changed.** A properties file shared with
  another client may ask to commit offsets or to create topics. kscribe keeps
  `enable.auto.commit`, `enable.auto.offset.store` and
  `allow.auto.create.topics` off whatever the file says, and prints a warning
  for each value it overrules.
- **Null keys with `--partition key`** go to a random partition, where a Java
  producer would use its sticky partitioner.
- **An unavailable partition** makes a bounded capture wait for it. Interrupt
  it (status 130) and capture the other partitions with `-p`.
- **ACLs.** Checked against Kafka 3.9.1 and 4.1.0 with the StandardAuthorizer
  ([#22](https://github.com/matsnowak/kafka-scribe/issues/22)). Capture needs
  Describe and Read on the topic and nothing else: no permission on any
  consumer group or on the cluster. The client library still asks for a group
  id (`kscribe`, or `-X group.id=...`) and the broker refuses that group's
  coordinator lookup, which kscribe ignores; no group is created. Replay needs
  Describe and Write on the target topic; it does not need `IdempotentWrite`
  on the cluster.

## Related tools

- [kcat](https://github.com/edenhill/kcat) is the general-purpose Kafka CLI:
  producing and consuming by hand, listing metadata, many output formats. Use
  it to look around. kscribe covers the round trip: what it writes, it can
  send back unchanged.
- MirrorMaker 2 and cluster linking replicate topics continuously between
  clusters. kscribe is for bounded slices that you keep as files, review, edit
  and replay on demand.

## Status

kafka-scribe is at 0.1: the three commands above work and are covered by unit
tests and an end-to-end suite that runs against Apache Kafka 3.9 and 4.1 in CI.
The code has had one independent review; its findings are fixed or listed
under [Limits](#limits-worth-knowing).
The capture format is stable ([policy](docs/format.md#stability)); command-line
flags may still change before 1.0. The roadmap lives in the
[issue tracker](https://github.com/matsnowak/kafka-scribe/issues).

## Contributing

`just check` runs the lints and unit tests, `just kafka-up && just e2e` runs
the end-to-end suite. See [CONTRIBUTING.md](CONTRIBUTING.md), the
[design decisions](docs/adr/) and [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
