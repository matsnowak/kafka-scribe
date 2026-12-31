//! End-to-end tests: the real `kscribe` binary against a real Kafka broker.
//!
//! Every test is `#[ignore]`d so a plain `cargo test` needs no broker. Start the
//! broker from `docker-compose.yml` (it listens on `localhost:19092`) and run
//!
//! ```text
//! cargo test --test e2e -- --ignored
//! ```
//!
//! `KSCRIBE_TEST_BROKERS` overrides the broker address. Every topic these tests
//! create is named `e2e-<test>-<pid>-<nanos>`, so runs never collide.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kafka_scribe::record::{Header, Record};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Header as KafkaHeader, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use tempfile::TempDir;

const BASE_TS: i64 = 1_700_000_000_000;
const WAIT: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn brokers() -> String {
    std::env::var("KSCRIBE_TEST_BROKERS").unwrap_or_else(|_| "localhost:19092".to_owned())
}

fn client_config() -> ClientConfig {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", brokers());
    config
}

fn meta_consumer() -> BaseConsumer {
    client_config()
        .set("group.id", "e2e-meta")
        .create()
        .unwrap()
}

/// `e2e-<label>-<pid>-<nanos>`: unique per call.
fn topic_name(label: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "e2e-{}-{}-{nanos}",
        label.replace('_', "-"),
        std::process::id()
    )
}

/// Creates a topic with a unique name, which never expires records by time.
///
/// `BASE_TS` is years ago, so under a broker's default retention every record
/// has expired when it arrives and is deleted at the next retention check.
async fn new_topic(label: &str, partitions: i32) -> String {
    let name = topic_name(label);
    let admin: AdminClient<DefaultClientContext> = client_config().create().unwrap();
    let results = admin
        .create_topics(
            &[NewTopic::new(&name, partitions, TopicReplication::Fixed(1))
                .set("retention.ms", "-1")],
            &AdminOptions::new(),
        )
        .await
        .unwrap();
    for result in results {
        if let Err((topic, code)) = result {
            panic!("creating topic {topic}: {code}");
        }
    }
    wait_until_ready(&name, partitions);
    name
}

/// Waits until the broker serves metadata for every partition with a leader, so
/// that a command run right after creation does not race the topic's setup.
fn wait_until_ready(name: &str, partitions: i32) {
    let consumer = meta_consumer();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ready = consumer
            .fetch_metadata(Some(name), Duration::from_secs(10))
            .map(|metadata| {
                metadata.topics().iter().any(|t| {
                    t.name() == name
                        && t.error().is_none()
                        && t.partitions().len() == usize::try_from(partitions).unwrap()
                        && t.partitions()
                            .iter()
                            .all(|p| p.error().is_none() && p.leader() >= 0)
                })
            })
            .unwrap_or(false);
        if ready {
            return;
        }
        assert!(Instant::now() < deadline, "topic {name} never became ready");
        thread::sleep(Duration::from_millis(50));
    }
}

fn topic_exists(name: &str) -> bool {
    let metadata = meta_consumer()
        .fetch_metadata(Some(name), Duration::from_secs(10))
        .unwrap();
    metadata
        .topics()
        .iter()
        .any(|t| t.name() == name && t.error().is_none() && !t.partitions().is_empty())
}

/// Checks for a few seconds that the topic does not appear. A broker creates
/// a topic a moment after the request that caused it, so looking once, right
/// after the command, proves nothing.
fn assert_stays_missing(name: &str, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        assert!(!topic_exists(name), "{what} created the topic {name}");
        thread::sleep(Duration::from_millis(250));
    }
}

/// The offset `group` has committed for partition 0 of `topic`, if any.
fn committed_offset(group: &str, topic: &str) -> Option<i64> {
    let consumer: BaseConsumer = client_config().set("group.id", group).create().unwrap();
    let mut partitions = rdkafka::TopicPartitionList::new();
    partitions.add_partition(topic, 0);
    // Like `group_names`: a broker that just started answers "not
    // coordinator" or "coordinator load in progress" for a few seconds.
    let deadline = Instant::now() + Duration::from_secs(30);
    let committed = loop {
        match consumer.committed_offsets(partitions.clone(), Duration::from_secs(10)) {
            Ok(committed) => break committed,
            Err(error) => {
                assert!(
                    Instant::now() < deadline,
                    "committed offsets of {group}: {error}"
                );
                thread::sleep(Duration::from_millis(200));
            }
        }
    };
    match committed.find_partition(topic, 0).unwrap().offset() {
        rdkafka::Offset::Offset(offset) => Some(offset),
        _ => None,
    }
}

/// Messages in the topic, counted from the broker's watermarks.
fn message_count(name: &str) -> i64 {
    let consumer = meta_consumer();
    let metadata = consumer
        .fetch_metadata(Some(name), Duration::from_secs(10))
        .unwrap();
    let mut total = 0;
    for topic in metadata.topics() {
        for partition in topic.partitions() {
            // A partition of a freshly created topic can refuse offset queries
            // for a moment while its leader is elected.
            let deadline = Instant::now() + Duration::from_secs(30);
            let (low, high) = loop {
                match consumer.fetch_watermarks(name, partition.id(), Duration::from_secs(10)) {
                    Ok(watermarks) => break watermarks,
                    Err(error) => {
                        assert!(Instant::now() < deadline, "watermarks of {name}: {error}");
                        thread::sleep(Duration::from_millis(50));
                    }
                }
            };
            total += high - low;
        }
    }
    total
}

fn group_names() -> Vec<String> {
    // A broker that just started answers with "coordinator load in progress"
    // until its group metadata is loaded.
    let consumer = meta_consumer();
    let deadline = Instant::now() + Duration::from_secs(30);
    let groups = loop {
        match consumer.fetch_group_list(None, Duration::from_secs(10)) {
            Ok(groups) => break groups,
            Err(error) => {
                assert!(Instant::now() < deadline, "listing groups: {error}");
                thread::sleep(Duration::from_millis(100));
            }
        }
    };
    groups
        .groups()
        .iter()
        .map(|g| g.name().to_owned())
        .collect()
}

/// A message to produce, with every field explicit.
struct Msg {
    partition: i32,
    timestamp: i64,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    headers: Vec<(String, Option<Vec<u8>>)>,
}

impl Msg {
    fn new(partition: i32, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>) -> Self {
        Msg {
            partition,
            timestamp,
            key: key.map(<[u8]>::to_vec),
            value: value.map(<[u8]>::to_vec),
            headers: Vec::new(),
        }
    }

    fn text(partition: i32, timestamp: i64, key: &str, value: &str) -> Self {
        Msg::new(
            partition,
            timestamp,
            Some(key.as_bytes()),
            Some(value.as_bytes()),
        )
    }

    fn header(mut self, key: &str, value: Option<&[u8]>) -> Self {
        self.headers
            .push((key.to_owned(), value.map(<[u8]>::to_vec)));
        self
    }

    /// The capture record this message should produce, minus topic and offset.
    fn expected(&self) -> Record {
        Record {
            partition: Some(self.partition),
            timestamp: Some(self.timestamp),
            key: self.key.clone(),
            value: self.value.clone(),
            headers: self
                .headers
                .iter()
                .map(|(key, value)| Header {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
            ..Record::default()
        }
    }
}

/// `n` plain messages spread over `partitions` partitions, timestamps `BASE_TS + i`.
fn numbered(n: i64, partitions: i64) -> Vec<Msg> {
    (0..n)
        .map(|i| {
            Msg::text(
                i32::try_from(i % partitions).unwrap(),
                BASE_TS + i,
                &format!("k{i}"),
                &format!("v{i}"),
            )
        })
        .collect()
}

async fn produce(topic: &str, messages: &[Msg]) {
    let producer: FutureProducer = client_config().create().unwrap();
    let mut deliveries = Vec::new();
    for msg in messages {
        let mut headers = OwnedHeaders::new();
        for (key, value) in &msg.headers {
            headers = headers.insert(KafkaHeader {
                key,
                value: value.as_deref(),
            });
        }
        let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(topic)
            .partition(msg.partition)
            .timestamp(msg.timestamp)
            .headers(headers);
        if let Some(key) = &msg.key {
            record = record.key(key);
        }
        if let Some(value) = &msg.value {
            record = record.payload(value);
        }
        match producer.send_result(record) {
            Ok(delivery) => deliveries.push(delivery),
            Err((error, _)) => panic!("enqueueing a message: {error}"),
        }
    }
    for delivery in futures::future::join_all(deliveries).await {
        if let Err((error, _)) = delivery.unwrap() {
            panic!("producing a message: {error}");
        }
    }
}

/// Capture lines for `messages`, as `kscribe capture` would have written them.
fn capture_lines(messages: &[Msg], topic: &str) -> String {
    let mut text = String::new();
    for (offset, msg) in messages.iter().enumerate() {
        let mut record = msg.expected();
        record.topic = Some(topic.to_owned());
        record.offset = Some(i64::try_from(offset).unwrap());
        text.push_str(&record.to_json_line());
        text.push('\n');
    }
    text
}

// -- running the binary -------------------------------------------------------

struct Outcome {
    code: Option<i32>,
    stdout: String,
    stderr: String,
    elapsed: Duration,
}

impl Outcome {
    fn assert_success(&self) {
        assert_eq!(self.code, Some(0), "stderr: {}", self.stderr);
    }

    fn assert_failure(&self) {
        assert_eq!(
            self.code,
            Some(1),
            "stdout: {}\nstderr: {}",
            self.stdout,
            self.stderr
        );
    }
}

/// A `kscribe` command with the ambient configuration removed.
fn command(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_kscribe"));
    command
        .args(args)
        .env_remove("KSCRIBE_BROKERS")
        .env_remove("KSCRIBE_CONFIG_FILE");
    command
}

/// A command that talks to the test broker.
fn broker_command(args: &[&str]) -> Command {
    let mut command = command(args);
    command.args(["-b", &brokers()]);
    command
}

/// Runs the command to completion, killing it if it outlives [`WAIT`].
fn finish(mut command: Command, stdin: Option<&str>) -> Outcome {
    command
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let started = Instant::now();
    let mut child = command.spawn().unwrap();
    let pid = child.id();
    if let Some(input) = stdin {
        let mut pipe = child.stdin.take().unwrap();
        pipe.write_all(input.as_bytes()).unwrap();
    }
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(child.wait_with_output());
    });
    let Ok(output) = rx.recv_timeout(WAIT) else {
        let _ = Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status();
        panic!("kscribe did not exit within {WAIT:?}");
    };
    let output = output.unwrap();
    Outcome {
        code: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        elapsed: started.elapsed(),
    }
}

fn run(args: &[&str]) -> Outcome {
    finish(broker_command(args), None)
}

fn path_str(path: &Path) -> &str {
    path.to_str().unwrap()
}

fn write_file(dir: &TempDir, name: &str, content: &str) -> PathBuf {
    let path = dir.path().join(name);
    std::fs::write(&path, content).unwrap();
    path
}

/// Captures `topic` to a fresh file in `dir` and returns the records.
fn capture(dir: &TempDir, topic: &str, extra: &[&str]) -> Vec<Record> {
    let file = dir.path().join(format!("{}.jsonl", topic_name("capture")));
    let mut args = vec!["capture", topic, "-o", path_str(&file)];
    args.extend_from_slice(extra);
    run(&args).assert_success();
    read_capture(&file)
}

fn read_capture(path: &Path) -> Vec<Record> {
    parse_lines(&std::fs::read_to_string(path).unwrap())
}

fn parse_lines(text: &str) -> Vec<Record> {
    text.lines()
        .map(|line| Record::from_json_line(line).unwrap_or_else(|e| panic!("{e}: {line}")))
        .collect()
}

/// Records grouped by partition, in file order.
fn by_partition_raw(records: &[Record]) -> BTreeMap<i32, Vec<Record>> {
    let mut grouped: BTreeMap<i32, Vec<Record>> = BTreeMap::new();
    for record in records {
        grouped
            .entry(record.partition.unwrap())
            .or_default()
            .push(record.clone());
    }
    grouped
}

/// Like [`by_partition_raw`], with topic and offset blanked so records compare
/// across topics.
fn by_partition(records: &[Record]) -> BTreeMap<i32, Vec<Record>> {
    let mut grouped = by_partition_raw(records);
    for record in grouped.values_mut().flatten() {
        record.topic = None;
        record.offset = None;
    }
    grouped
}

fn expected_by_partition(messages: &[Msg]) -> BTreeMap<i32, Vec<Record>> {
    let records: Vec<Record> = messages.iter().map(Msg::expected).collect();
    by_partition(&records)
}

/// Sorted values as text, with `<null>` for tombstones.
fn values(records: &[Record]) -> Vec<String> {
    let mut values: Vec<String> = records
        .iter()
        .map(|r| {
            r.value.as_deref().map_or_else(
                || "<null>".to_owned(),
                |v| String::from_utf8_lossy(v).into_owned(),
            )
        })
        .collect();
    values.sort();
    values
}

// ---------------------------------------------------------------------------
// 1. Fidelity
// ---------------------------------------------------------------------------

fn fidelity_fixture() -> Vec<Msg> {
    let binary = [0x00u8, 0xff, 0xfe];
    vec![
        Msg::text(0, BASE_TS, "user-1", "héllo wörld ✓").header("trace", Some(b"abc")),
        Msg::new(0, BASE_TS + 1, Some(b"bin-value"), Some(&binary)),
        Msg::new(
            1,
            BASE_TS + 2,
            Some(&[0xc3, 0x28, 0x00, 0xff]),
            Some(b"binary key"),
        ),
        Msg::new(1, BASE_TS + 3, Some(b"tombstone"), None),
        Msg::new(2, BASE_TS + 4, Some(b"empty-value"), Some(b"")),
        Msg::new(2, BASE_TS + 5, None, Some(b"null key")),
        Msg::text(0, BASE_TS + 6, "dups", "duplicate headers")
            .header("h", Some(b"1"))
            .header("h", Some(b"2"))
            .header("other", Some(b"x"))
            .header("h", Some(b"3")),
        Msg::text(1, BASE_TS + 7, "nullhdr", "null header value")
            .header("empty", Some(b""))
            .header("nothing", None),
        Msg::text(2, BASE_TS + 8, "binhdr", "binary header value")
            .header("blob", Some(&[0x00, 0x80, 0xff, 0x0a])),
        Msg::text(
            0,
            BASE_TS + 9,
            "multi",
            "line one\nline two\r\n\tline three\n",
        ),
        Msg::text(1, BASE_TS + 10, "user-1", "second in partition 1"),
        Msg::text(2, BASE_TS + 11, "user-1", "second in partition 2"),
    ]
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn round_trip_through_capture_and_replay_preserves_every_field() {
    let source = new_topic("rt-source", 3).await;
    let target = new_topic("rt-target", 3).await;
    let messages = fidelity_fixture();
    produce(&source, &messages).await;
    let dir = TempDir::new().unwrap();

    let a = capture(&dir, &source, &[]);
    assert_eq!(a.len(), messages.len());
    // Per-partition file order is offset order, with no gaps in a fresh topic.
    for (partition, records) in &by_partition_raw(&a) {
        let offsets: Vec<i64> = records.iter().map(|r| r.offset.unwrap()).collect();
        let expected: Vec<i64> = (0..i64::try_from(offsets.len()).unwrap()).collect();
        assert_eq!(offsets, expected, "partition {partition}");
    }
    // The capture itself matches what was produced.
    assert_eq!(by_partition(&a), expected_by_partition(&messages));

    let file_a = write_file(
        &dir,
        "a.jsonl",
        &a.iter()
            .map(|r| r.to_json_line() + "\n")
            .collect::<String>(),
    );
    let replay = run(&["replay", path_str(&file_a), "--topic", &target]);
    replay.assert_success();
    assert!(
        replay.stderr.contains("replayed 12 messages"),
        "{}",
        replay.stderr
    );

    let b = capture(&dir, &target, &[]);
    assert_eq!(b.len(), a.len());
    assert_eq!(by_partition(&b), by_partition(&a));
}

// ---------------------------------------------------------------------------
// 2. Capture is bounded and leaves no trace
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn capture_exits_on_its_own_and_commits_no_consumer_group() {
    let topic = new_topic("no-group", 3).await;
    produce(&topic, &numbered(9, 3)).await;
    let dir = TempDir::new().unwrap();

    // `capture` kills the process after WAIT if it does not exit by itself.
    let records = capture(&dir, &topic, &[]);
    assert_eq!(records.len(), 9);

    let groups = group_names();
    assert!(!groups.iter().any(|g| g == "kscribe"), "groups: {groups:?}");
    assert_eq!(committed_offset("kscribe", &topic), None);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn capture_commits_nothing_even_when_the_properties_ask_for_it() {
    let topic = new_topic("no-commit", 1).await;
    produce(&topic, &numbered(200, 1)).await;
    let dir = TempDir::new().unwrap();
    let group = topic_name("shared-group");

    // What a properties file shared with an ordinary consumer may hold.
    let records = capture(
        &dir,
        &topic,
        &[
            "-X",
            &format!("group.id={group}"),
            "-X",
            "enable.auto.commit=true",
            "-X",
            "enable.auto.offset.store=true",
            "-X",
            "auto.commit.interval.ms=10",
        ],
    );
    assert_eq!(records.len(), 200);

    assert_eq!(
        committed_offset(&group, &topic),
        None,
        "capture committed offsets to {group}"
    );
}

// ---------------------------------------------------------------------------
// 3. Limits and filters
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn count_stops_after_n_messages() {
    let topic = new_topic("count", 3).await;
    produce(&topic, &numbered(30, 3)).await;
    let dir = TempDir::new().unwrap();

    assert_eq!(capture(&dir, &topic, &["--count", "4"]).len(), 4);
    assert_eq!(capture(&dir, &topic, &["-n", "1"]).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn partitions_flag_reads_only_the_requested_partitions() {
    let topic = new_topic("partitions", 3).await;
    let messages = numbered(30, 3);
    produce(&topic, &messages).await;
    let dir = TempDir::new().unwrap();

    let only_one = capture(&dir, &topic, &["--partitions", "1"]);
    assert_eq!(only_one.len(), 10);
    assert_eq!(
        by_partition(&only_one)[&1],
        expected_by_partition(&messages)[&1]
    );

    let two = capture(&dir, &topic, &["-p", "0,2"]);
    assert_eq!(two.len(), 20);
    assert!(two.iter().all(|r| r.partition != Some(1)));
}

fn filter_fixture() -> Vec<Msg> {
    vec![
        Msg::text(0, BASE_TS, "user-1", "alpha order").header("env", Some(b"prod")),
        Msg::text(0, BASE_TS + 1, "user-2", "beta order").header("env", Some(b"dev")),
        Msg::text(1, BASE_TS + 2, "user-1", "gamma refund").header("env", Some(b"prod")),
        Msg::new(1, BASE_TS + 3, None, Some(b"delta order")),
        Msg::text(2, BASE_TS + 4, "admin-9", "epsilon refund")
            .header("env", Some(b"prod"))
            .header("trace", Some(b"x")),
        Msg::new(2, BASE_TS + 5, Some(b"user-3"), None),
    ]
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn key_regex_keeps_only_records_with_a_matching_key() {
    let topic = new_topic("key-regex", 3).await;
    produce(&topic, &filter_fixture()).await;
    let dir = TempDir::new().unwrap();

    let exact = capture(&dir, &topic, &["--key-regex", "^user-1$"]);
    assert_eq!(values(&exact), ["alpha order", "gamma refund"]);

    // Unanchored match; null keys and other keys are excluded.
    let prefix = capture(&dir, &topic, &["-k", "user"]);
    assert_eq!(prefix.len(), 4);
    assert!(prefix.iter().all(|r| r.key.is_some()));

    let file = dir.path().join("scanned.jsonl");
    let outcome = run(&["capture", &topic, "-k", "^user-1$", "-o", path_str(&file)]);
    outcome.assert_success();
    assert!(outcome.stderr.contains("6 scanned"), "{}", outcome.stderr);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn value_regex_keeps_only_records_with_a_matching_value() {
    let topic = new_topic("value-regex", 3).await;
    produce(&topic, &filter_fixture()).await;
    let dir = TempDir::new().unwrap();

    let refunds = capture(&dir, &topic, &["--value-regex", "refund$"]);
    assert_eq!(values(&refunds), ["epsilon refund", "gamma refund"]);

    // A tombstone has no value to match.
    let anything = capture(&dir, &topic, &["--value-regex", ".*"]);
    assert_eq!(anything.len(), 5);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn header_filter_keeps_only_records_carrying_that_header() {
    let topic = new_topic("header", 3).await;
    produce(&topic, &filter_fixture()).await;
    let dir = TempDir::new().unwrap();

    let prod = capture(&dir, &topic, &["--header", "env=prod"]);
    assert_eq!(
        values(&prod),
        ["alpha order", "epsilon refund", "gamma refund"]
    );

    let both = capture(
        &dir,
        &topic,
        &["--header", "env=prod", "--header", "trace=x"],
    );
    assert_eq!(values(&both), ["epsilon refund"]);

    let none = capture(&dir, &topic, &["--header", "env=staging"]);
    assert!(none.is_empty());
}

// ---------------------------------------------------------------------------
// 4-6. Positions and empty topics
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn from_and_until_select_timestamps_in_a_half_open_window() {
    let topic = new_topic("window", 3).await;
    produce(&topic, &numbered(30, 3)).await;
    let dir = TempDir::new().unwrap();
    let from = (BASE_TS + 10).to_string();
    let until = (BASE_TS + 20).to_string();

    let window = capture(&dir, &topic, &["--from", &from, "--until", &until]);
    let mut timestamps: Vec<i64> = window.iter().map(|r| r.timestamp.unwrap()).collect();
    timestamps.sort_unstable();
    let expected: Vec<i64> = (BASE_TS + 10..BASE_TS + 20).collect();
    assert_eq!(timestamps, expected);

    let from_only = capture(&dir, &topic, &["--from", &from]);
    assert_eq!(from_only.len(), 20);
    let until_only = capture(&dir, &topic, &["--until", &until]);
    assert_eq!(until_only.len(), 20);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn from_end_captures_nothing_and_succeeds() {
    let topic = new_topic("from-end", 3).await;
    produce(&topic, &numbered(9, 3)).await;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("out.jsonl");

    let outcome = run(&["capture", &topic, "--from", "end", "-o", path_str(&file)]);
    outcome.assert_success();
    assert!(
        outcome.stderr.contains("captured 0 messages"),
        "{}",
        outcome.stderr
    );
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn capturing_an_empty_topic_succeeds_with_empty_output() {
    let topic = new_topic("empty", 3).await;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("out.jsonl");

    let outcome = run(&["capture", &topic, "-o", path_str(&file)]);
    outcome.assert_success();
    assert!(
        outcome.stderr.contains("captured 0 messages"),
        "{}",
        outcome.stderr
    );
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "");

    let to_stdout = run(&["capture", &topic]);
    to_stdout.assert_success();
    assert_eq!(to_stdout.stdout, "");
}

/// Sends `values` to partition 0 inside one transaction, then commits or
/// aborts it. Either way the transaction ends with a marker that takes up an
/// offset of its own.
fn produce_in_transaction(topic: &str, values: &[&str], commit: bool) {
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

    let producer: BaseProducer = client_config()
        .set("transactional.id", topic_name("txn"))
        .create()
        .unwrap();
    let wait = Duration::from_secs(30);
    producer.init_transactions(wait).unwrap();
    producer.begin_transaction().unwrap();
    for value in values {
        producer
            .send(
                BaseRecord::<str, str>::to(topic)
                    .partition(0)
                    .key("k")
                    .payload(value),
            )
            .map_err(|(error, _)| error)
            .unwrap();
    }
    // Delivery reports have to be served before the transaction can end.
    producer.flush(wait).unwrap();
    if commit {
        producer.commit_transaction(wait).unwrap();
    } else {
        producer.abort_transaction(wait).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn transaction_markers_and_aborted_records_are_not_reported_as_missing() {
    let dir = TempDir::new().unwrap();

    // Ends with a commit marker; an aborted transaction sits in the middle.
    let committed_last = new_topic("txn-commit", 1).await;
    produce_in_transaction(&committed_last, &["a", "b", "c"], true);
    produce_in_transaction(&committed_last, &["x", "y"], false);
    produce_in_transaction(&committed_last, &["d"], true);
    // Ends with aborted records and their marker.
    let aborted_last = new_topic("txn-abort", 1).await;
    produce_in_transaction(&aborted_last, &["a", "b"], true);
    produce_in_transaction(&aborted_last, &["x", "y", "z"], false);

    for (topic, expected) in [
        (&committed_last, vec!["a", "b", "c", "d"]),
        (&aborted_last, vec!["a", "b"]),
    ] {
        let file = dir.path().join(format!("{topic}.jsonl"));
        let outcome = run(&["capture", topic, "-o", path_str(&file)]);
        outcome.assert_success();
        assert_eq!(values(&read_capture(&file)), expected);
        // Every offset up to the end was read or skipped on purpose, so
        // neither kscribe's warning about a partition that ended early nor
        // the client library's own end-of-partition notice may appear.
        assert!(
            !outcome.stderr.contains("ended at offset") && !outcome.stderr.contains("WARN"),
            "{}",
            outcome.stderr
        );
    }
}

/// The offsets a plain consumer finds in partition 0 of `topic`.
fn readable_offsets(topic: &str) -> Vec<i64> {
    let consumer: BaseConsumer = client_config()
        .set("group.id", "e2e-meta")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .create()
        .unwrap();
    let mut assignment = rdkafka::TopicPartitionList::new();
    assignment
        .add_partition_offset(topic, 0, rdkafka::Offset::Beginning)
        .unwrap();
    consumer.assign(&assignment).unwrap();
    let mut offsets = Vec::new();
    loop {
        match consumer.poll(Duration::from_secs(10)) {
            Some(Ok(message)) => offsets.push(message.offset()),
            Some(Err(rdkafka::error::KafkaError::PartitionEOF(_))) => return offsets,
            Some(Err(error)) => panic!("reading {topic}: {error}"),
            None => panic!("reading {topic}: no end of partition"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn a_compacted_topic_is_captured_with_its_offsets_and_without_warnings() {
    // Every record starts a segment of its own, and only the last segment is
    // exempt from compaction.
    let topic = new_compacted_topic(
        "compacted",
        &[
            ("segment.ms", "1"),
            ("min.cleanable.dirty.ratio", "0.01"),
            ("min.compaction.lag.ms", "0"),
        ],
    )
    .await;
    let at = |offset: i64| BASE_TS + offset * 1_000;
    for (offset, key) in (0..).zip(["a", "b", "c", "c", "a", "d"]) {
        let value = format!("{key}{offset}");
        produce(&topic, &[Msg::text(0, at(offset), key, &value)]).await;
    }
    // Offsets 0 and 2 are superseded. The broker looks for work every fifteen
    // seconds.
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let offsets = readable_offsets(&topic);
        if offsets == [1, 3, 4, 5] {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "never compacted; still holds offsets {offsets:?}"
        );
        thread::sleep(Duration::from_millis(500));
    }

    let dir = TempDir::new().unwrap();
    // Stopping at offset 3 leaves a range whose last offset is a gap.
    let until = at(3).to_string();
    for (name, extra, expected) in [
        (
            "all.jsonl",
            vec![],
            vec![(1, "b1"), (3, "c3"), (4, "a4"), (5, "d5")],
        ),
        ("until.jsonl", vec!["--until", &until], vec![(1, "b1")]),
    ] {
        let file = dir.path().join(name);
        let mut args = vec!["capture", &topic, "-o", path_str(&file)];
        args.extend(extra);
        let outcome = run(&args);
        outcome.assert_success();
        let records = read_capture(&file);
        let captured: Vec<_> = records
            .iter()
            .map(|r| {
                let value = std::str::from_utf8(r.value.as_deref().unwrap()).unwrap();
                (r.offset.unwrap(), value)
            })
            .collect();
        assert_eq!(captured, expected, "{name}");
        // Compaction is not a loss, so nothing may be reported as unread.
        assert!(
            !outcome.stderr.contains("ended at offset") && !outcome.stderr.contains("WARN"),
            "{name}: {}",
            outcome.stderr
        );
    }
}

// ---------------------------------------------------------------------------
// 7-8. Output handling
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn without_output_flag_records_go_to_stdout_and_summary_to_stderr() {
    let topic = new_topic("stdout", 3).await;
    produce(&topic, &numbered(5, 3)).await;

    let outcome = run(&["capture", &topic]);
    outcome.assert_success();
    assert_eq!(parse_lines(&outcome.stdout).len(), 5);
    assert!(outcome.stdout.ends_with('\n'));
    assert!(
        outcome
            .stderr
            .contains("captured 5 messages from 3 partitions"),
        "{}",
        outcome.stderr
    );
    assert!(!outcome.stderr.contains("\"offset\""), "{}", outcome.stderr);

    // `-o -` means standard output too.
    let dash = run(&["capture", &topic, "-o", "-"]);
    dash.assert_success();
    assert_eq!(parse_lines(&dash.stdout).len(), 5);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn existing_output_file_is_kept_unless_forced() {
    let topic = new_topic("overwrite", 1).await;
    produce(&topic, &numbered(3, 1)).await;
    let dir = TempDir::new().unwrap();
    let file = write_file(&dir, "out.jsonl", "precious\n");

    let refused = run(&["capture", &topic, "-o", path_str(&file)]);
    refused.assert_failure();
    assert!(
        refused.stderr.contains("already exists"),
        "{}",
        refused.stderr
    );
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "precious\n");

    let forced = run(&["capture", &topic, "-o", path_str(&file), "--force"]);
    forced.assert_success();
    assert_eq!(read_capture(&file).len(), 3);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn created_capture_file_is_readable_by_the_owner_only() {
    use std::os::unix::fs::PermissionsExt;

    let topic = new_topic("mode", 1).await;
    produce(&topic, &numbered(1, 1)).await;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("out.jsonl");

    run(&["capture", &topic, "-o", path_str(&file)]).assert_success();
    let mode = std::fs::metadata(&file).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn forced_overwrite_also_restricts_a_file_that_was_world_readable() {
    use std::os::unix::fs::PermissionsExt;

    let topic = new_topic("mode-force", 1).await;
    produce(&topic, &numbered(1, 1)).await;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("out.jsonl");
    std::fs::write(&file, "old contents\n").unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();

    run(&["capture", &topic, "-o", path_str(&file), "--force"]).assert_success();
    let mode = std::fs::metadata(&file).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn a_bare_number_that_looks_like_seconds_is_refused_as_a_position() {
    let topic = new_topic("seconds", 1).await;
    let refused = run(&["capture", &topic, "--from", "1700000000"]);
    refused.assert_failure();
    assert!(
        refused
            .stderr
            .contains("too small to be epoch milliseconds"),
        "{}",
        refused.stderr
    );
}

// ---------------------------------------------------------------------------
// 9. Unknown topics
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn unknown_topic_is_an_error_for_capture_and_replay_and_is_not_created() {
    let missing = topic_name("missing");
    let dir = TempDir::new().unwrap();
    let out = dir.path().join("out.jsonl");

    let captured = run(&["capture", &missing, "-o", path_str(&out)]);
    captured.assert_failure();
    assert!(
        captured.stderr.contains("does not exist"),
        "{}",
        captured.stderr
    );
    assert!(!out.exists(), "capture left an output file behind");

    let input = write_file(&dir, "in.jsonl", &capture_lines(&numbered(1, 1), &missing));
    let replayed = run(&["replay", path_str(&input), "--topic", &missing]);
    replayed.assert_failure();
    assert!(
        replayed.stderr.contains("does not exist"),
        "{}",
        replayed.stderr
    );

    assert_stays_missing(&missing, "capture or replay");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn no_topic_is_created_even_when_the_properties_allow_it() {
    let dir = TempDir::new().unwrap();
    let allow = ["-X", "allow.auto.create.topics=true"];

    let missing = topic_name("missing-capture");
    let out = dir.path().join("out.jsonl");
    let mut args = vec!["capture", &missing, "-o", path_str(&out)];
    args.extend_from_slice(&allow);
    run(&args).assert_failure();
    assert_stays_missing(&missing, "capture");

    let missing = topic_name("missing-replay");
    let input = write_file(&dir, "in.jsonl", &capture_lines(&numbered(1, 1), &missing));
    let mut args = vec!["replay", path_str(&input), "--topic", &missing];
    args.extend_from_slice(&allow);
    run(&args).assert_failure();
    assert_stays_missing(&missing, "replay");
}

// ---------------------------------------------------------------------------
// 10-13. Replay options
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn partition_original_needs_enough_partitions_and_key_mode_repartitions() {
    let source = new_topic("repart-source", 3).await;
    let narrow = new_topic("repart-narrow", 1).await;
    let narrow_ok = new_topic("repart-narrow-ok", 1).await;
    let messages = numbered(12, 3);
    produce(&source, &messages).await;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("a.jsonl");
    run(&["capture", &source, "-o", path_str(&file)]).assert_success();

    let refused = run(&[
        "replay",
        path_str(&file),
        "-t",
        &narrow,
        "--partition",
        "original",
    ]);
    refused.assert_failure();
    assert!(
        refused.stderr.contains("--partition key"),
        "{}",
        refused.stderr
    );

    run(&[
        "replay",
        path_str(&file),
        "-t",
        &narrow_ok,
        "--partition",
        "key",
    ])
    .assert_success();
    let records = capture(&dir, &narrow_ok, &[]);
    assert_eq!(records.len(), messages.len());
    assert!(records.iter().all(|r| r.partition == Some(0)));
    let mut expected: Vec<String> = (0..12).map(|i| format!("v{i}")).collect();
    expected.sort();
    assert_eq!(values(&records), expected);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn timestamps_now_replaces_recorded_timestamps_with_the_send_time() {
    let target = new_topic("ts-now", 3).await;
    let dir = TempDir::new().unwrap();
    let input = write_file(&dir, "in.jsonl", &capture_lines(&numbered(6, 3), "orig"));

    run(&[
        "replay",
        path_str(&input),
        "-t",
        &target,
        "--timestamps",
        "now",
    ])
    .assert_success();

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let now = i64::try_from(now).unwrap();
    let records = capture(&dir, &target, &[]);
    assert_eq!(records.len(), 6);
    for record in &records {
        let ts = record.timestamp.unwrap();
        assert!(
            (now - ts).abs() < 5 * 60 * 1000,
            "timestamp {ts} is not near {now}"
        );
    }
}

fn now_ms() -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    i64::try_from(now).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn timestamps_shift_moves_the_capture_to_the_run_time_and_keeps_the_spacing() {
    let target = new_topic("ts-shift", 3).await;
    let dir = TempDir::new().unwrap();
    // The first record in the file is the origin; the third is earlier than it.
    let recorded = [
        BASE_TS + 4_000,
        BASE_TS + 5_000,
        BASE_TS + 2_000,
        BASE_TS + 9_000,
        BASE_TS + 6_500,
        BASE_TS + 7_000,
    ];
    let messages: Vec<Msg> = recorded
        .iter()
        .enumerate()
        .map(|(i, timestamp)| {
            Msg::text(
                i32::try_from(i % 3).unwrap(),
                *timestamp,
                &format!("k{i}"),
                &format!("v{i}"),
            )
        })
        .collect();
    let input = write_file(&dir, "in.jsonl", &capture_lines(&messages, "orig"));

    let before = now_ms();
    run(&[
        "replay",
        path_str(&input),
        "-t",
        &target,
        "--timestamps",
        "shift",
    ])
    .assert_success();
    let after = now_ms();

    let records = capture(&dir, &target, &[]);
    assert_eq!(records.len(), 6);
    let stamp = |key: &str| -> i64 {
        records
            .iter()
            .find(|r| r.key.as_deref() == Some(key.as_bytes()))
            .unwrap()
            .timestamp
            .unwrap()
    };
    let start = stamp("k0");
    assert!(
        (before..=after).contains(&start),
        "the first stamp {start} is not the run time, between {before} and {after}"
    );
    for (i, timestamp) in recorded.iter().enumerate() {
        assert_eq!(
            stamp(&format!("k{i}")) - start,
            timestamp - recorded[0],
            "distance of record k{i} from the first"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn add_header_appends_after_the_original_headers() {
    let source = new_topic("addhdr-source", 3).await;
    let target = new_topic("addhdr-target", 3).await;
    let messages = vec![
        Msg::text(0, BASE_TS, "a", "plain"),
        Msg::text(1, BASE_TS + 1, "b", "with headers")
            .header("h", Some(b"1"))
            .header("h", Some(b"2")),
        Msg::text(2, BASE_TS + 2, "c", "already replayed").header("replayed", Some(b"false")),
    ];
    produce(&source, &messages).await;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("a.jsonl");
    run(&["capture", &source, "-o", path_str(&file)]).assert_success();

    run(&[
        "replay",
        path_str(&file),
        "-t",
        &target,
        "--add-header",
        "replayed=true",
    ])
    .assert_success();

    let replayed = by_partition(&capture(&dir, &target, &[]));
    let mut expected = expected_by_partition(&messages);
    for record in expected.values_mut().flatten() {
        record.headers.push(Header::text("replayed", "true"));
    }
    assert_eq!(replayed, expected);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn replay_reads_a_minimal_hand_written_record_from_stdin() {
    let target = new_topic("stdin", 3).await;
    let dir = TempDir::new().unwrap();

    let outcome = finish(
        broker_command(&["replay", "-", "--topic", &target]),
        Some("{\"key\":\"k\",\"value\":\"v\"}\n"),
    );
    outcome.assert_success();
    assert!(
        outcome.stderr.contains("replayed 1 message "),
        "{}",
        outcome.stderr
    );

    let records = capture(&dir, &target, &[]);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_deref(), Some(&b"k"[..]));
    assert_eq!(records[0].value.as_deref(), Some(&b"v"[..]));
    assert!(records[0].headers.is_empty());
}

// ---------------------------------------------------------------------------
// 14-16. Failure handling, dry run, pacing
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn invalid_line_fails_naming_the_line_after_delivering_earlier_records() {
    let target = new_topic("badline", 3).await;
    let dir = TempDir::new().unwrap();
    let good = capture_lines(&numbered(1, 3), "orig");
    let input = write_file(&dir, "in.jsonl", &format!("{good}this is not json\n{good}"));

    let outcome = run(&["replay", path_str(&input), "-t", &target]);
    outcome.assert_failure();
    assert!(outcome.stderr.contains("line 2"), "{}", outcome.stderr);

    let records = capture(&dir, &target, &[]);
    assert_eq!(
        records.len(),
        1,
        "only the record before the bad line is delivered"
    );
    assert_eq!(values(&records), ["v0"]);
}

/// Creates a single-partition compacted topic, which refuses records without
/// a key, with `extra` topic settings.
async fn new_compacted_topic(label: &str, extra: &[(&str, &str)]) -> String {
    let name = topic_name(label);
    let admin: AdminClient<DefaultClientContext> = client_config().create().unwrap();
    let mut topic =
        NewTopic::new(&name, 1, TopicReplication::Fixed(1)).set("cleanup.policy", "compact");
    for (key, value) in extra {
        topic = topic.set(key, value);
    }
    let results = admin
        .create_topics(&[topic], &AdminOptions::new())
        .await
        .unwrap();
    for result in results {
        if let Err((topic, code)) = result {
            panic!("creating topic {topic}: {code}");
        }
    }
    wait_until_ready(&name, 1);
    name
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn a_record_the_broker_rejects_is_not_followed_by_later_ones() {
    let target = new_compacted_topic("rejected", &[]).await;
    let dir = TempDir::new().unwrap();
    // The third record has no key, which a compacted topic refuses.
    let input = write_file(
        &dir,
        "in.jsonl",
        concat!(
            "{\"partition\":0,\"key\":\"a\",\"value\":\"v0\"}\n",
            "{\"partition\":0,\"key\":\"b\",\"value\":\"v1\"}\n",
            "{\"partition\":0,\"key\":null,\"value\":\"v2\"}\n",
            "{\"partition\":0,\"key\":\"c\",\"value\":\"v3\"}\n",
            "{\"partition\":0,\"key\":\"d\",\"value\":\"v4\"}\n",
        ),
    );

    // One record per request, so the records after the refused one travel in
    // requests of their own, which the producer could otherwise send again.
    let outcome = run(&[
        "replay",
        path_str(&input),
        "-t",
        &target,
        "-X",
        "batch.num.messages=1",
        "-X",
        "linger.ms=0",
    ]);
    outcome.assert_failure();

    let records = capture(&dir, &target, &[]);
    assert_eq!(
        values(&records),
        ["v0", "v1"],
        "nothing after the refused record may reach the topic; stderr: {}",
        outcome.stderr
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn dry_run_needs_no_brokers_and_sends_nothing() {
    let target = new_topic("dry-run", 3).await;
    let dir = TempDir::new().unwrap();
    let input = write_file(&dir, "in.jsonl", &capture_lines(&numbered(5, 3), "orig"));

    // No `-b`, and `command` scrubs KSCRIBE_BROKERS from the environment.
    let outcome = finish(
        command(&["replay", path_str(&input), "--topic", &target, "--dry-run"]),
        None,
    );
    outcome.assert_success();
    assert!(
        outcome.stderr.contains("5 messages would be sent"),
        "{}",
        outcome.stderr
    );
    assert!(
        outcome.stderr.contains("nothing was sent"),
        "{}",
        outcome.stderr
    );
    assert_eq!(message_count(&target), 0);
}

/// Needs no broker. An interrupted replay must exit even though its input, a
/// pipe that is still open, has nothing more to give.
#[test]
#[ignore = "needs Kafka: just e2e"]
fn an_interrupted_replay_does_not_wait_for_its_idle_input() {
    let mut child = command(&["replay", "-", "--topic", "anything", "--dry-run"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // kscribe reads its input only once it handles signals. A blank line, which
    // it skips, longer than any pipe buffer is written in full only after that,
    // however slowly the process starts.
    let mut input = child.stdin.take().unwrap();
    let mut blank = vec![b' '; 2 << 20];
    blank.push(b'\n');
    input.write_all(&blank).unwrap();
    // From here on the input is idle but open. Let kscribe catch up with it.
    thread::sleep(Duration::from_secs(1));

    let interrupted = Instant::now();
    Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .unwrap();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if interrupted.elapsed() > Duration::from_secs(10) {
            let _ = child.kill();
            panic!("kscribe was still waiting for its input 10 s after the interrupt");
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(130));
    drop(input);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn rate_limits_replay_to_messages_per_second() {
    let target = new_topic("rate", 3).await;
    let dir = TempDir::new().unwrap();
    let input = write_file(&dir, "in.jsonl", &capture_lines(&numbered(10, 3), "orig"));

    let outcome = run(&["replay", path_str(&input), "-t", &target, "--rate", "20"]);
    outcome.assert_success();
    // Ten messages at 20/s need at least nine intervals of 50 ms.
    assert!(
        outcome.elapsed >= Duration::from_millis(400),
        "took only {:?}",
        outcome.elapsed
    );
    assert_eq!(message_count(&target), 10);
}

// ---------------------------------------------------------------------------
// 17. Follow
// ---------------------------------------------------------------------------

/// Forwards each line of `reader` over a channel from a helper thread.
fn lines_of(reader: impl std::io::Read + Send + 'static) -> mpsc::Receiver<String> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(reader).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    rx
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn follow_streams_new_records_and_exits_cleanly_on_sigint() {
    let topic = new_topic("follow", 3).await;
    let mut command = broker_command(&["capture", &topic, "--follow"]);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let pid = child.id();
    let stdout = lines_of(child.stdout.take().unwrap());
    let stderr = lines_of(child.stderr.take().unwrap());
    let (exit_tx, exit_rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = exit_tx.send(child.wait());
    });

    // Wait until the capture reports that it is following.
    let mut stderr_text = String::new();
    let deadline = Instant::now() + WAIT;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let line = stderr
            .recv_timeout(left)
            .unwrap_or_else(|_| panic!("no `following` line; stderr so far: {stderr_text}"));
        stderr_text.push_str(&line);
        stderr_text.push('\n');
        if line.contains("following") {
            break;
        }
    }

    let messages = numbered(3, 3);
    produce(&topic, &messages).await;

    let mut lines = Vec::new();
    while lines.len() < 3 {
        let line = stdout
            .recv_timeout(WAIT)
            .unwrap_or_else(|_| panic!("got only {} of 3 lines: {lines:?}", lines.len()));
        lines.push(line);
    }
    let records = parse_lines(&lines.join("\n"));
    assert_eq!(by_partition(&records), expected_by_partition(&messages));

    Command::new("kill")
        .args(["-INT", &pid.to_string()])
        .status()
        .unwrap();
    let status = exit_rx.recv_timeout(WAIT).unwrap_or_else(|_| {
        let _ = Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status();
        panic!("kscribe ignored SIGINT");
    });
    assert_eq!(status.unwrap().code(), Some(0));

    for line in stderr.iter() {
        stderr_text.push_str(&line);
        stderr_text.push('\n');
    }
    assert!(stderr_text.contains("interrupted"), "{stderr_text}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn second_interrupt_ends_a_capture_stuck_on_a_full_pipe() {
    let topic = new_topic("stuck", 1).await;
    let messages: Vec<Msg> = (0..4_000)
        .map(|i| Msg::text(0, BASE_TS + i, &format!("k{i}"), &"x".repeat(300)))
        .collect();
    produce(&topic, &messages).await;

    let mut command = broker_command(&["capture", &topic]);
    // Nobody reads standard output, so the capture blocks on a full pipe.
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let pid = child.id().to_string();
    let mut stdout = child.stdout.take().unwrap();
    let stderr = lines_of(child.stderr.take().unwrap());
    let send_int = || {
        Command::new("kill").args(["-INT", &pid]).status().unwrap();
    };

    // The first byte shows that the capture runs, and so handles signals. Then
    // give it time to fill the pipe.
    std::io::Read::read_exact(&mut stdout, &mut [0]).unwrap();
    thread::sleep(Duration::from_secs(3));
    assert!(child.try_wait().unwrap().is_none(), "exited before SIGINT");
    send_int();
    thread::sleep(Duration::from_secs(1));
    if child.try_wait().unwrap().is_some() {
        panic!("the first SIGINT already ended the process; it was not stuck");
    }
    send_int();

    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("a second SIGINT did not end the process");
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(130));
    let text: Vec<String> = stderr.iter().collect();
    assert!(
        text.iter().any(|line| line.contains("interrupted again")),
        "{text:?}"
    );
}

// ---------------------------------------------------------------------------
// 18. Unreachable cluster
// ---------------------------------------------------------------------------

#[test]
#[ignore = "needs Kafka: just e2e"]
fn unreachable_broker_fails_fast_with_a_clear_message() {
    let outcome = finish(
        command(&[
            "capture",
            "anything",
            "-b",
            "localhost:1",
            "--timeout",
            "2s",
        ]),
        None,
    );
    outcome.assert_failure();
    assert!(
        outcome.stderr.contains("cannot reach the cluster"),
        "{}",
        outcome.stderr
    );
    assert!(
        outcome.elapsed < Duration::from_secs(10),
        "took {:?}",
        outcome.elapsed
    );
}

// ---------------------------------------------------------------------------
// 19. Stats
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: just e2e"]
async fn stats_reports_the_message_count_and_every_partition() {
    let topic = new_topic("stats", 3).await;
    produce(&topic, &numbered(12, 3)).await;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("a.jsonl");
    run(&["capture", &topic, "-o", path_str(&file)]).assert_success();

    let text = finish(command(&["stats", path_str(&file)]), None);
    text.assert_success();
    let first = text.stdout.lines().next().unwrap();
    assert_eq!(
        first.split_whitespace().collect::<Vec<_>>(),
        ["messages", "12"]
    );
    let rows: Vec<Vec<&str>> = text
        .stdout
        .lines()
        .map(|l| l.split_whitespace().collect())
        .collect();
    for partition in ["0", "1", "2"] {
        let row = rows
            .iter()
            .find(|cells| {
                cells.first() == Some(&topic.as_str()) && cells.get(1) == Some(&partition)
            })
            .unwrap_or_else(|| panic!("no row for partition {partition}:\n{}", text.stdout));
        assert_eq!(row[2], "4", "{row:?}");
    }

    let json = finish(command(&["stats", path_str(&file), "--json"]), None);
    json.assert_success();
    let parsed: serde_json::Value = serde_json::from_str(&json.stdout).unwrap();
    assert_eq!(parsed["messages"], 12);
    assert_eq!(parsed["partitions"].as_array().unwrap().len(), 3);
}
