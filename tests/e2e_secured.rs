//! End-to-end tests against a Kafka broker with SASL and ACLs.
//!
//! These answer one question: what permissions does a principal need to
//! `capture` and to `replay`? Every test is `#[ignore]`d so a plain
//! `cargo test` needs no broker. Start the broker from
//! `docker-compose.secured.yml` (it listens on `localhost:19093`) and run
//!
//! ```text
//! cargo test --test e2e_secured -- --ignored
//! ```
//!
//! `KSCRIBE_TEST_SECURED_BROKERS` overrides the broker address. The users are
//! `admin` (super user), `reader` and `writer`. Their passwords are written
//! down once, in `docker-compose.secured.yml`, and read from there.
//! Tests set ACLs with `kafka-acls.sh` inside the container, so `docker` must
//! be on the path. Every topic is named `sec-<test>-<pid>-<nanos>`, and every
//! ACL is scoped to such a topic, so runs never collide.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kafka_scribe::record::Record;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Offset, TopicPartitionList};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(60);
const BASE_TS: i64 = 1_700_000_000_000;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn brokers() -> String {
    std::env::var("KSCRIBE_TEST_SECURED_BROKERS").unwrap_or_else(|_| "localhost:19093".to_owned())
}

/// The password of a test user, read from the broker's own configuration so
/// that it is written down in one place.
fn password(user: &str) -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/docker-compose.secured.yml");
    let compose = std::fs::read_to_string(path).unwrap();
    let marker = format!("user_{user}=\"");
    let start = compose
        .find(&marker)
        .unwrap_or_else(|| panic!("no user `{user}` in {path}"))
        + marker.len();
    compose[start..].split('"').next().unwrap().to_owned()
}

/// A password the broker will refuse for `user`.
fn wrong_password(user: &str) -> String {
    format!("{}-wrong", password(user))
}

/// A client configuration that signs in as `user`.
fn client_config_as(user: &str, password: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", brokers())
        .set("security.protocol", "SASL_PLAINTEXT")
        .set("sasl.mechanism", "PLAIN")
        .set("sasl.username", user)
        .set("sasl.password", password);
    config
}

fn admin_config() -> ClientConfig {
    client_config_as("admin", &password("admin"))
}

fn meta_consumer() -> BaseConsumer {
    admin_config().set("group.id", "sec-meta").create().unwrap()
}

/// `-X` arguments that sign in as `user`.
fn sasl_args(user: &str, password: &str) -> Vec<String> {
    [
        "security.protocol=SASL_PLAINTEXT".to_owned(),
        "sasl.mechanism=PLAIN".to_owned(),
        format!("sasl.username={user}"),
        format!("sasl.password={password}"),
    ]
    .into_iter()
    .flat_map(|property| ["-X".to_owned(), property])
    .collect()
}

/// `sec-<label>-<pid>-<nanos>`: unique per call.
fn topic_name(label: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "sec-{}-{}-{nanos}",
        label.replace('_', "-"),
        std::process::id()
    )
}

/// Creates a one-partition topic as `admin` and waits until it has a leader.
///
/// The topic never expires records by time: `BASE_TS` is years ago, so under
/// a broker's default retention every record has expired when it arrives and
/// is deleted at the next retention check.
async fn new_topic(label: &str) -> String {
    let name = topic_name(label);
    let admin: AdminClient<DefaultClientContext> = admin_config().create().unwrap();
    let results = admin
        .create_topics(
            &[NewTopic::new(&name, 1, TopicReplication::Fixed(1)).set("retention.ms", "-1")],
            &AdminOptions::new(),
        )
        .await
        .unwrap();
    for result in results {
        if let Err((topic, code)) = result {
            panic!("creating topic {topic}: {code}");
        }
    }
    let consumer = meta_consumer();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ready = consumer
            .fetch_metadata(Some(&name), Duration::from_secs(10))
            .map(|metadata| {
                metadata.topics().iter().any(|t| {
                    t.name() == name
                        && t.error().is_none()
                        && t.partitions()
                            .iter()
                            .all(|p| p.error().is_none() && p.leader() >= 0)
                })
            })
            .unwrap_or(false);
        if ready {
            return name;
        }
        assert!(Instant::now() < deadline, "topic {name} never became ready");
        thread::sleep(Duration::from_millis(100));
    }
}

/// Adds ACLs with `kafka-acls.sh` inside the container and waits until the
/// broker enforces them.
///
/// The client library in use cannot create ACLs, so this goes through the
/// broker's own tool on its unauthenticated in-container listener. The tool
/// returns when the controller has accepted the ACLs; the broker applies them
/// after that, more than a second later when it is busy.
async fn acl(user: &str, topic: &str, operations: &[&str]) {
    let compose = Path::new(env!("CARGO_MANIFEST_DIR")).join("docker-compose.secured.yml");
    let mut command = Command::new("docker");
    command
        .args(["compose", "-f"])
        .arg(compose)
        .args([
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-acls.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--add",
            "--force",
            "--allow-principal",
            &format!("User:{user}"),
            "--topic",
            topic,
        ])
        .stdin(Stdio::null());
    for operation in operations {
        command.args(["--operation", operation]);
    }
    let output = command.output().expect("running docker compose exec");
    assert!(
        output.status.success(),
        "kafka-acls.sh failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    for operation in operations {
        while let Err(error) = try_operation(user, topic, operation).await {
            assert!(
                Instant::now() < deadline,
                "{user} never got {operation} on {topic}: {error}"
            );
            thread::sleep(Duration::from_millis(100));
        }
    }
}

/// Performs `operation` on `topic` as `user`, leaving the topic unchanged.
async fn try_operation(user: &str, topic: &str, operation: &str) -> KafkaResult<()> {
    let mut config = client_config_as(user, &password(user));
    match operation {
        "Describe" => {
            let consumer: BaseConsumer = config.create()?;
            let metadata = consumer.fetch_metadata(Some(topic), Duration::from_secs(10))?;
            match metadata.topics().iter().find_map(|t| t.error()) {
                Some(error) => Err(KafkaError::MetadataFetch(error.into())),
                None => Ok(()),
            }
        }
        "Read" => {
            let consumer: BaseConsumer = config
                .set("group.id", "sec-acl")
                .set("enable.auto.commit", "false")
                .set("enable.partition.eof", "true")
                .create()?;
            let mut start = TopicPartitionList::new();
            start.add_partition_offset(topic, 0, Offset::Offset(0))?;
            consumer.assign(&start)?;
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                match consumer.poll(Duration::from_millis(100)) {
                    // No test grants a group, and reading does not need one.
                    None
                    | Some(Err(KafkaError::MessageConsumption(
                        RDKafkaErrorCode::GroupAuthorizationFailed,
                    ))) => {}
                    Some(Ok(_) | Err(KafkaError::PartitionEOF(_))) => return Ok(()),
                    Some(Err(error)) => return Err(error),
                }
            }
            Err(KafkaError::MessageConsumption(
                RDKafkaErrorCode::OperationTimedOut,
            ))
        }
        // The broker checks the permission before the size, so refusing this
        // record for its size (over the default 1 MiB) means Write is allowed.
        "Write" => {
            let producer: FutureProducer = config
                .set("message.max.bytes", "2000000")
                .set("message.timeout.ms", "10000")
                .create()?;
            let payload = vec![0; 1_500_000];
            let record = FutureRecord::<(), _>::to(topic)
                .partition(0)
                .payload(&payload);
            match producer.send(record, Duration::from_secs(10)).await {
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge), _)) => {
                    Ok(())
                }
                Err((error, _)) => Err(error),
                Ok(_) => panic!("the broker stored the record that only checks for Write"),
            }
        }
        other => panic!("no check for operation {other}"),
    }
}

/// Produces records numbered `first..first + n` to partition 0 as `admin`.
async fn produce(topic: &str, first: i64, n: i64) {
    let producer: FutureProducer = admin_config().create().unwrap();
    for i in first..first + n {
        let (key, value) = (format!("k{i}"), format!("v{i}"));
        let record = FutureRecord::to(topic)
            .partition(0)
            .timestamp(BASE_TS + i)
            .key(&key)
            .payload(&value);
        if let Err((error, _)) = producer.send(record, Duration::from_secs(30)).await {
            panic!("producing record {i}: {error}");
        }
    }
}

/// Messages in the topic, from its watermarks, retrying while a leader is elected.
fn message_count(topic: &str) -> i64 {
    let consumer = meta_consumer();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match consumer.fetch_watermarks(topic, 0, Duration::from_secs(10)) {
            Ok((low, high)) => return high - low,
            Err(error) => {
                assert!(Instant::now() < deadline, "watermarks of {topic}: {error}");
                thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// Names of the consumer groups, retrying while the coordinator loads.
fn group_names() -> Vec<String> {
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

struct Outcome {
    code: Option<i32>,
    stderr: String,
    elapsed: Duration,
}

impl Outcome {
    fn assert_success(&self) {
        assert_eq!(self.code, Some(0), "stderr: {}", self.stderr);
    }

    fn assert_failure(&self) {
        assert_eq!(self.code, Some(1), "stderr: {}", self.stderr);
    }
}

fn kscribe(args: &[String]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_kscribe"));
    command
        .args(args)
        .args(["-b", &brokers()])
        .env_remove("KSCRIBE_BROKERS")
        .env_remove("KSCRIBE_CONFIG_FILE");
    command
}

fn strings(args: &[&str]) -> Vec<String> {
    args.iter().map(|a| (*a).to_owned()).collect()
}

/// Runs the command to completion, killing it if it outlives [`WAIT`].
fn finish(mut command: Command) -> Outcome {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let started = Instant::now();
    let child = command.spawn().unwrap();
    let pid = child.id();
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
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        elapsed: started.elapsed(),
    }
}

/// Captures `topic` to a file in `dir` with `extra` arguments.
fn capture(dir: &TempDir, name: &str, topic: &str, extra: &[String]) -> (Outcome, PathBuf) {
    let file = dir.path().join(format!("{name}.jsonl"));
    let mut args = strings(&["capture", topic, "-o", file.to_str().unwrap()]);
    args.extend_from_slice(extra);
    (finish(kscribe(&args)), file)
}

fn read_capture(path: &Path) -> Vec<Record> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| Record::from_json_line(line).unwrap_or_else(|e| panic!("{e}: {line}")))
        .collect()
}

fn assert_numbered(records: &[Record], n: i64) {
    assert_eq!(records.len(), usize::try_from(n).unwrap(), "{records:?}");
    for (i, record) in records.iter().enumerate() {
        assert_eq!(record.offset, Some(i64::try_from(i).unwrap()));
        assert_eq!(record.key.as_deref(), Some(format!("k{i}").as_bytes()));
        assert_eq!(record.value.as_deref(), Some(format!("v{i}").as_bytes()));
    }
}

/// A capture file of `n` numbered records for partition 0.
fn write_capture_file(dir: &TempDir, n: i64) -> PathBuf {
    let mut text = String::new();
    for i in 0..n {
        let record = Record {
            topic: Some("source".to_owned()),
            partition: Some(0),
            offset: Some(i),
            timestamp: Some(BASE_TS + i),
            key: Some(format!("k{i}").into_bytes()),
            value: Some(format!("v{i}").into_bytes()),
            ..Record::default()
        };
        text.push_str(&record.to_json_line());
        text.push('\n');
    }
    let path = dir.path().join("input.jsonl");
    std::fs::write(&path, text).unwrap();
    path
}

// ---------------------------------------------------------------------------
// Capture
// ---------------------------------------------------------------------------

/// The key question: Describe and Read on the topic, nothing on any group or
/// the cluster, is enough to capture.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the secured broker: just e2e-secured"]
async fn topic_acls_alone_are_enough_to_capture() {
    let topic = new_topic("capture").await;
    produce(&topic, 0, 5).await;
    acl("reader", &topic, &["Describe", "Read"]).await;
    let dir = TempDir::new().unwrap();

    let (outcome, file) = capture(&dir, "a", &topic, &sasl_args("reader", &password("reader")));
    outcome.assert_success();
    assert_numbered(&read_capture(&file), 5);
    assert!(outcome.stderr.contains("captured 5"), "{}", outcome.stderr);
    // The refused group lookup is not worth a warning: nothing depends on it.
    assert!(!outcome.stderr.contains("WARN"), "{}", outcome.stderr);

    // Credentials from a properties file give the same result.
    let properties = dir.path().join("reader.properties");
    std::fs::write(
        &properties,
        format!(
            "# test credentials\n\
             security.protocol=SASL_PLAINTEXT\n\
             sasl.mechanism=PLAIN\n\
             sasl.username=reader\n\
             sasl.password={}\n",
            password("reader")
        ),
    )
    .unwrap();
    let args = strings(&["-F", properties.to_str().unwrap()]);
    let (outcome, file) = capture(&dir, "b", &topic, &args);
    outcome.assert_success();
    assert_numbered(&read_capture(&file), 5);

    // Capturing must leave no consumer group behind.
    let groups = group_names();
    assert!(
        !groups.iter().any(|g| g == "kscribe"),
        "capture left a group behind: {groups:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the secured broker: just e2e-secured"]
async fn follow_with_topic_acls_alone_receives_new_records_and_stops_on_sigint() {
    let topic = new_topic("follow").await;
    produce(&topic, 0, 2).await;
    acl("reader", &topic, &["Describe", "Read"]).await;
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("follow.jsonl");

    let mut args = strings(&["capture", &topic, "--follow", "-o", file.to_str().unwrap()]);
    args.extend(sasl_args("reader", &password("reader")));
    let mut child = kscribe(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let stderr = child.stderr.take().unwrap();
    let (line_tx, lines) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = line_tx.send(line);
        }
    });
    let (exit_tx, exit_rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = exit_tx.send(child.wait());
    });

    // Wait until it reports that it is following, then produce more.
    let mut stderr_text = String::new();
    loop {
        let line = lines
            .recv_timeout(WAIT)
            .unwrap_or_else(|_| panic!("no `following` line; stderr so far: {stderr_text}"));
        stderr_text.push_str(&line);
        stderr_text.push('\n');
        if line.contains("following") {
            break;
        }
    }
    produce(&topic, 2, 3).await;

    // Following starts at the end, so only the three new records arrive.
    let deadline = Instant::now() + WAIT;
    while read_capture(&file).len() < 3 {
        assert!(
            Instant::now() < deadline,
            "only {} of 3 records arrived; stderr: {stderr_text}",
            read_capture(&file).len()
        );
        thread::sleep(Duration::from_millis(100));
    }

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
    assert_eq!(status.unwrap().code(), Some(0), "{stderr_text}");
    let records = read_capture(&file);
    assert_eq!(
        records.iter().map(|r| r.offset).collect::<Vec<_>>(),
        [Some(2), Some(3), Some(4)]
    );
    assert_eq!(records[0].key.as_deref(), Some(b"k2".as_slice()));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the secured broker: just e2e-secured"]
async fn capture_of_a_topic_without_acls_fails_with_a_clear_message() {
    let topic = new_topic("denied").await;
    produce(&topic, 0, 2).await;
    let dir = TempDir::new().unwrap();

    let (outcome, file) = capture(
        &dir,
        "denied",
        &topic,
        &sasl_args("reader", &password("reader")),
    );
    eprintln!("no ACL, stderr: {}", outcome.stderr);
    outcome.assert_failure();
    assert!(read_capture(&file).is_empty());
    assert!(
        outcome.stderr.contains(&topic) && outcome.stderr.to_lowercase().contains("authorization"),
        "the message should name the topic and say authorization failed: {}",
        outcome.stderr
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the secured broker: just e2e-secured"]
async fn a_wrong_password_fails_promptly_and_says_authentication() {
    let topic = new_topic("badpass").await;
    let dir = TempDir::new().unwrap();
    let mut args = strings(&["--timeout", "5s"]);
    args.extend(sasl_args("reader", &wrong_password("reader")));

    let (outcome, _) = capture(&dir, "badpass", &topic, &args);
    eprintln!("wrong password, stderr: {}", outcome.stderr);
    outcome.assert_failure();
    assert!(
        outcome.elapsed < Duration::from_secs(20),
        "took {:?}",
        outcome.elapsed
    );
    assert!(
        outcome.stderr.to_lowercase().contains("authentication"),
        "the message should mention authentication: {}",
        outcome.stderr
    );
}

// ---------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the secured broker: just e2e-secured"]
async fn topic_acls_alone_are_enough_to_replay() {
    let topic = new_topic("replay").await;
    acl("writer", &topic, &["Describe", "Write"]).await;
    let dir = TempDir::new().unwrap();
    let input = write_capture_file(&dir, 4);

    let mut args = strings(&["replay", input.to_str().unwrap(), "--topic", &topic]);
    args.extend(sasl_args("writer", &password("writer")));
    let outcome = finish(kscribe(&args));
    eprintln!("replay stderr:\n{}", outcome.stderr);
    outcome.assert_success();

    assert_eq!(message_count(&topic), 4);
    // Read them back as admin to check the content.
    let (check, file) = capture(
        &dir,
        "check",
        &topic,
        &sasl_args("admin", &password("admin")),
    );
    check.assert_success();
    let records = read_capture(&file);
    assert_eq!(records.len(), 4, "capture stderr:\n{}", check.stderr);
    assert_numbered(&records, 4);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the secured broker: just e2e-secured"]
async fn replay_without_write_permission_fails_and_writes_nothing() {
    let topic = new_topic("nowrite").await;
    acl("reader", &topic, &["Describe", "Read"]).await;
    let dir = TempDir::new().unwrap();
    let input = write_capture_file(&dir, 3);

    let mut args = strings(&["replay", input.to_str().unwrap(), "--topic", &topic]);
    args.extend(sasl_args("reader", &password("reader")));
    let outcome = finish(kscribe(&args));
    eprintln!("replay without Write, stderr: {}", outcome.stderr);
    outcome.assert_failure();
    // The final error line, not just a warning before it, must give the cause.
    let error = outcome
        .stderr
        .lines()
        .find(|line| line.starts_with("error:"))
        .unwrap_or_default();
    assert!(
        error.to_lowercase().contains("authorization"),
        "the error should say authorization failed: {}",
        outcome.stderr
    );
    assert_eq!(message_count(&topic), 0);
}
