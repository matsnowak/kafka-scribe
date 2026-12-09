//! Reading a topic as a [`RecordSource`].
//!
//! The source assigns partitions explicitly. It never joins a consumer group
//! and never commits offsets, so capturing from a production topic leaves no
//! trace on the cluster and cannot disturb its consumers.
//!
//! Unless told to follow, a capture is bounded: the end of each partition is
//! pinned when the capture starts, so a busy topic cannot keep it running
//! forever.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::metadata::Metadata;
use rdkafka::{Offset, TopicPartitionList};

use super::bounds::{Bounds, Verdict};
use super::{catch_quietly, describe, ClientOptions, QuietContext};
use crate::capture::RecordSource;
use crate::position::Position;
use crate::record::{Header, Record};

/// Which part of a topic to read.
#[derive(Debug, Clone)]
pub struct SourceOptions {
    /// Topic to read.
    pub topic: String,
    /// Partitions to read; all of them when `None`.
    pub partitions: Option<Vec<i32>>,
    /// Where to start in each partition.
    pub from: Position,
    /// Where to stop in each partition. Ignored when following.
    pub until: Position,
    /// Keep reading past the end until interrupted.
    pub follow: bool,
}

/// The offsets one partition will be read between.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionPlan {
    /// Partition number.
    pub partition: i32,
    /// First offset to read.
    pub start: i64,
    /// Offset to stop before; `None` when following.
    pub stop: Option<i64>,
}

impl PartitionPlan {
    /// Messages in range, counting offsets that compaction may have removed.
    pub fn span(&self) -> Option<i64> {
        self.stop.map(|stop| (stop - self.start).max(0))
    }
}

/// A topic, or a slice of it, as a stream of records.
pub struct KafkaSource {
    consumer: StreamConsumer<QuietContext>,
    plan: Vec<PartitionPlan>,
    /// Partitions still being read, with the offset to stop before.
    /// Empty and unused when following.
    bounds: Bounds,
    follow: bool,
    topic: String,
}

impl KafkaSource {
    /// Connects, resolves the offsets to read, and assigns the partitions.
    ///
    /// Makes blocking calls to the cluster, each bounded by
    /// [`ClientOptions::timeout`].
    pub fn connect(client: &ClientOptions, options: &SourceOptions) -> anyhow::Result<Self> {
        let config = client.config(
            &[
                // librdkafka refuses to assign partitions without a group id.
                // The group is never joined and nothing is committed to it; it
                // is a label only. Override it with `-X group.id=...` where
                // ACLs restrict group names.
                ("group.id", "kscribe"),
                // If retention removes the offset we are about to read, fail
                // rather than skip ahead without saying so.
                ("auto.offset.reset", "error"),
            ],
            &[
                // A capture never commits, whatever group the user names: a
                // real group's offsets must survive being captured.
                ("enable.auto.commit", "false"),
                ("enable.auto.offset.store", "false"),
                // Reading a misspelt topic must not create it.
                ("allow.auto.create.topics", "false"),
                // A bounded capture relies on the end-of-partition event to
                // finish.
                (
                    "enable.partition.eof",
                    if options.follow { "false" } else { "true" },
                ),
            ],
        );
        let context = QuietContext::default();
        let consumer: StreamConsumer<QuietContext> = config
            .create_with_context(context.clone())
            .map_err(|e| describe(&e).context("creating the Kafka consumer"))?;

        let topic = options.topic.as_str();
        let metadata = match consumer.fetch_metadata(Some(topic), client.timeout) {
            Ok(metadata) => metadata,
            Err(error) => {
                // Closing the client delivers its pending error notices, and
                // those say why the cluster could not be reached.
                drop(consumer);
                return Err(context.unreachable(&client.brokers, &error));
            }
        };
        context.mark_connected();
        let partitions = resolve_partitions(&metadata, client, options)?;

        let mut watermarks = BTreeMap::new();
        for &partition in &partitions {
            let (low, high) = retry_while_electing(client.timeout, || {
                consumer.fetch_watermarks(topic, partition, client.timeout)
            })
            .map_err(|e| {
                describe(&e).context(format!("fetching offsets of {topic}[{partition}]"))
            })?;
            watermarks.insert(partition, (low, high));
        }

        let starts = resolve_position(&consumer, client, topic, &watermarks, options.from)?;
        let stops = if options.follow {
            None
        } else {
            Some(resolve_position(
                &consumer,
                client,
                topic,
                &watermarks,
                options.until,
            )?)
        };

        let plan: Vec<PartitionPlan> = partitions
            .iter()
            .map(|partition| PartitionPlan {
                partition: *partition,
                start: starts[partition],
                stop: stops.as_ref().map(|stops| stops[partition]),
            })
            .collect();

        let mut assignment = TopicPartitionList::new();
        let mut remaining = BTreeMap::new();
        for p in &plan {
            match p.stop {
                Some(stop) if p.start >= stop => continue, // nothing in range
                Some(stop) => {
                    remaining.insert(p.partition, stop);
                }
                None => {}
            }
            assignment
                .add_partition_offset(topic, p.partition, Offset::Offset(p.start))
                .context("building the partition assignment")?;
        }
        if assignment.count() > 0 {
            consumer
                .assign(&assignment)
                .map_err(|e| describe(&e).context("assigning partitions"))?;
        }

        Ok(Self {
            consumer,
            plan,
            bounds: Bounds::new(remaining),
            follow: options.follow,
            topic: options.topic.clone(),
        })
    }

    /// The offsets each partition will be read between.
    pub fn plan(&self) -> &[PartitionPlan] {
        &self.plan
    }

    /// Pauses `partition` after it reached its stop offset or its end.
    fn pause_partition(&self, partition: i32) {
        let mut done = TopicPartitionList::new();
        done.add_partition(&self.topic, partition);
        if let Err(error) = self.consumer.pause(&done) {
            // Not fatal: messages past the stop offset are dropped in `next`.
            tracing::debug!(partition, %error, "could not pause a finished partition");
        }
    }

    /// Where the consumer is in `partition`: the next offset it would read.
    /// `None` when the consumer cannot say.
    fn position_of(&self, partition: i32) -> Option<i64> {
        let positions = match self.consumer.position() {
            Ok(positions) => positions,
            Err(error) => {
                tracing::debug!(partition, %error, "could not read the consumer position");
                return None;
            }
        };
        match positions
            .find_partition(&self.topic, partition)
            .map(|element| element.offset())
        {
            Some(Offset::Offset(offset)) => Some(offset),
            // Nothing consumed from this partition yet: it is at its start.
            _ => self
                .plan
                .iter()
                .find(|p| p.partition == partition)
                .map(|p| p.start),
        }
    }

    /// Handles the end of a partition in a bounded capture.
    fn on_partition_end(&mut self, partition: i32) {
        // Without a position the check is skipped, as if the stop was reached.
        let position = self.position_of(partition).unwrap_or(i64::MAX);
        if let Some(shortfall) = self.bounds.on_end(partition, position) {
            tracing::warn!(
                "partition {} of `{}` ended at offset {}, before the planned stop {}: \
                 {} offsets were not read",
                shortfall.partition,
                self.topic,
                shortfall.reached,
                shortfall.planned,
                shortfall.missing(),
            );
        }
        self.pause_partition(partition);
    }
}

impl RecordSource for KafkaSource {
    async fn next(&mut self) -> anyhow::Result<Option<Record>> {
        loop {
            if !self.follow && self.bounds.is_done() {
                return Ok(None);
            }
            // Convert to an owned record at once, so the borrow of the
            // consumer ends before the bookkeeping below.
            let received = match self.consumer.recv().await {
                Ok(message) => Ok(to_record(&message)),
                Err(error) => Err(error),
            };
            match received {
                Ok(record) => {
                    if self.follow {
                        return Ok(Some(record));
                    }
                    let (partition, offset) = (
                        record.partition.unwrap_or_default(),
                        record.offset.unwrap_or_default(),
                    );
                    // A drop without `finishes` is a record fetched before the
                    // partition was paused.
                    let (keep, finishes) = match self.bounds.on_record(partition, offset) {
                        Verdict::Drop { finishes } => (false, finishes),
                        Verdict::Keep { finishes } => (true, finishes),
                    };
                    if finishes {
                        self.pause_partition(partition);
                    }
                    if keep {
                        return Ok(Some(record));
                    }
                }
                // The partition ended before its stop offset: the tail of the
                // range holds no readable messages (compaction, transaction
                // markers), so there is nothing more to wait for.
                Err(KafkaError::PartitionEOF(partition)) => {
                    if !self.follow {
                        self.on_partition_end(partition);
                    }
                }
                // librdkafka looks up a coordinator for the group id it makes
                // us configure. Reading assigned partitions does not involve
                // the group, so a principal without group permissions can
                // still capture.
                Err(KafkaError::MessageConsumption(RDKafkaErrorCode::GroupAuthorizationFailed)) => {
                    tracing::debug!("no permission on the consumer group; not needed, continuing");
                }
                Err(error) => {
                    return Err(
                        describe(&error).context(format!("reading from topic `{}`", self.topic))
                    );
                }
            }
        }
    }
}

/// Lists the partitions to read, checking that the topic and every requested
/// partition exist.
fn resolve_partitions(
    metadata: &Metadata,
    client: &ClientOptions,
    options: &SourceOptions,
) -> anyhow::Result<Vec<i32>> {
    let topic = options.topic.as_str();
    let found = metadata.topics().iter().find(|t| t.name() == topic);
    if let Some(error) = found.and_then(|t| t.error()) {
        let code = RDKafkaErrorCode::from(error);
        if code != RDKafkaErrorCode::UnknownTopicOrPartition {
            bail!("cannot read topic `{topic}` on {}: {code}", client.brokers);
        }
    }
    let existing: BTreeSet<i32> = found
        .filter(|t| t.error().is_none())
        .map(|t| t.partitions().iter().map(|p| p.id()).collect())
        .unwrap_or_default();
    if existing.is_empty() {
        bail!("topic `{topic}` does not exist on {}", client.brokers);
    }
    match &options.partitions {
        None => Ok(existing.into_iter().collect()),
        Some(requested) => {
            let requested: BTreeSet<i32> = requested.iter().copied().collect();
            if let Some(missing) = requested.difference(&existing).next() {
                bail!(
                    "topic `{topic}` has no partition {missing} (it has {})",
                    existing.len()
                );
            }
            Ok(requested.into_iter().collect())
        }
    }
}

/// Turns a position into one concrete offset per partition, clamped to the
/// partition's retained range.
fn resolve_position(
    consumer: &StreamConsumer<QuietContext>,
    client: &ClientOptions,
    topic: &str,
    watermarks: &BTreeMap<i32, (i64, i64)>,
    position: Position,
) -> anyhow::Result<BTreeMap<i32, i64>> {
    let timestamp = match position {
        Position::Beginning => return Ok(watermarks.iter().map(|(p, w)| (*p, w.0)).collect()),
        Position::End => return Ok(watermarks.iter().map(|(p, w)| (*p, w.1)).collect()),
        Position::Timestamp(timestamp) => timestamp,
    };

    let mut query = TopicPartitionList::new();
    for partition in watermarks.keys() {
        query
            .add_partition_offset(topic, *partition, Offset::Offset(timestamp))
            .context("building the timestamp lookup")?;
    }
    let found = retry_while_electing(client.timeout, || {
        let found = consumer.offsets_for_times(query.clone(), client.timeout)?;
        for element in found.elements() {
            element.error()?;
        }
        Ok(found)
    })
    .map_err(|e| describe(&e).context(format!("looking up offsets of `{topic}` by timestamp")))?;

    let mut offsets = BTreeMap::new();
    for element in found.elements() {
        let Some(&(low, high)) = watermarks.get(&element.partition()) else {
            continue;
        };
        let offset = match element.offset() {
            Offset::Offset(offset) => offset.clamp(low, high),
            // No message at or after the timestamp: the position is the end.
            _ => high,
        };
        offsets.insert(element.partition(), offset);
    }
    for (partition, (_, high)) in watermarks {
        offsets.entry(*partition).or_insert(*high);
    }
    Ok(offsets)
}

/// Runs a lookup again while it fails because a partition has no leader yet,
/// for at most `patience`.
///
/// A topic that was just created, or a broker that just restarted, answers
/// offset queries with a leader error for a moment. That is not worth failing
/// a capture over.
fn retry_while_electing<T>(
    patience: Duration,
    mut lookup: impl FnMut() -> KafkaResult<T>,
) -> KafkaResult<T> {
    let deadline = Instant::now() + patience;
    loop {
        match lookup() {
            Err(error)
                if matches!(
                    error.rdkafka_error_code(),
                    Some(
                        RDKafkaErrorCode::NotLeaderForPartition
                            | RDKafkaErrorCode::LeaderNotAvailable
                    )
                ) && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(100));
            }
            result => return result,
        }
    }
}

fn to_record(message: &BorrowedMessage<'_>) -> Record {
    Record {
        topic: Some(message.topic().to_owned()),
        partition: Some(message.partition()),
        offset: Some(message.offset()),
        timestamp: message.timestamp().to_millis(),
        key: message.key().map(<[u8]>::to_vec),
        value: message.payload().map(<[u8]>::to_vec),
        headers: read_headers(message),
    }
}

/// Copies the headers of a message.
///
/// Kafka defines header keys as UTF-8 strings and its own clients enforce
/// that, but a broker stores whatever bytes it is sent. `rdkafka` panics on a
/// key that is not UTF-8, so each header is read behind a guard: an unreadable
/// one is left out with a warning instead of taking the capture down.
fn read_headers(message: &BorrowedMessage<'_>) -> Vec<Header> {
    let Some(headers) = message.headers() else {
        return Vec::new();
    };
    let mut copied = Vec::with_capacity(headers.count());
    let mut unreadable = 0usize;
    for index in 0..headers.count() {
        match catch_quietly(|| headers.try_get(index)) {
            Some(Some(header)) => copied.push(Header {
                key: header.key.to_owned(),
                value: header.value.map(<[u8]>::to_vec),
            }),
            Some(None) => {}
            None => unreadable += 1,
        }
    }
    if unreadable > 0 {
        tracing::warn!(
            "{}[{}] offset {}: left out {unreadable} header(s) whose key is not valid UTF-8",
            message.topic(),
            message.partition(),
            message.offset(),
        );
    }
    copied
}
