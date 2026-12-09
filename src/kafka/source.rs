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
use rdkafka::{Offset, TopicPartitionList};

use super::{describe, ClientOptions, QuietContext};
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
    remaining: BTreeMap<i32, i64>,
    follow: bool,
    topic: String,
}

impl KafkaSource {
    /// Connects, resolves the offsets to read, and assigns the partitions.
    ///
    /// Makes blocking calls to the cluster, each bounded by
    /// [`ClientOptions::timeout`].
    pub fn connect(client: &ClientOptions, options: &SourceOptions) -> anyhow::Result<Self> {
        let consumer: StreamConsumer<QuietContext> = client
            .config(&[
                // Required by librdkafka for a consumer; never used, because we
                // assign partitions ourselves and never commit.
                ("group.id", "kscribe"),
                ("enable.auto.commit", "false"),
                ("enable.auto.offset.store", "false"),
                (
                    "enable.partition.eof",
                    if options.follow { "false" } else { "true" },
                ),
                ("auto.offset.reset", "earliest"),
            ])
            .create_with_context(QuietContext)
            .map_err(|e| describe(&e).context("creating the Kafka consumer"))?;

        let topic = options.topic.as_str();
        let partitions = resolve_partitions(&consumer, client, options)?;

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
            remaining,
            follow: options.follow,
            topic: options.topic.clone(),
        })
    }

    /// The offsets each partition will be read between.
    pub fn plan(&self) -> &[PartitionPlan] {
        &self.plan
    }

    /// Stops reading `partition`: it reached its stop offset or its end.
    fn finish_partition(&mut self, partition: i32) {
        if self.remaining.remove(&partition).is_none() {
            return;
        }
        let mut done = TopicPartitionList::new();
        done.add_partition(&self.topic, partition);
        if let Err(error) = self.consumer.pause(&done) {
            // Not fatal: messages past the stop offset are dropped in `next`.
            tracing::debug!(partition, %error, "could not pause a finished partition");
        }
    }
}

impl RecordSource for KafkaSource {
    async fn next(&mut self) -> anyhow::Result<Option<Record>> {
        loop {
            if !self.follow && self.remaining.is_empty() {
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
                    let Some(&stop) = self.remaining.get(&partition) else {
                        continue; // fetched before the partition was paused
                    };
                    if offset >= stop {
                        self.finish_partition(partition);
                        continue;
                    }
                    if offset + 1 >= stop {
                        self.finish_partition(partition);
                    }
                    return Ok(Some(record));
                }
                // The partition ended before its stop offset: the tail of the
                // range holds no readable messages (compaction, transaction
                // markers), so there is nothing more to wait for.
                Err(KafkaError::PartitionEOF(partition)) => {
                    if !self.follow {
                        self.finish_partition(partition);
                    }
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
    consumer: &StreamConsumer<QuietContext>,
    client: &ClientOptions,
    options: &SourceOptions,
) -> anyhow::Result<Vec<i32>> {
    let topic = options.topic.as_str();
    let metadata = consumer
        .fetch_metadata(Some(topic), client.timeout)
        .map_err(|e| {
            describe(&e).context(format!("cannot reach the cluster at {}", client.brokers))
        })?;
    let existing: BTreeSet<i32> = metadata
        .topics()
        .iter()
        .filter(|t| t.name() == topic && t.error().is_none())
        .flat_map(|t| t.partitions().iter().map(|p| p.id()))
        .collect();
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
    let headers = message
        .headers()
        .map(|headers| {
            headers
                .iter()
                .map(|h| Header {
                    key: h.key.to_owned(),
                    value: h.value.map(<[u8]>::to_vec),
                })
                .collect()
        })
        .unwrap_or_default();
    Record {
        topic: Some(message.topic().to_owned()),
        partition: Some(message.partition()),
        offset: Some(message.offset()),
        timestamp: message.timestamp().to_millis(),
        key: message.key().map(<[u8]>::to_vec),
        value: message.payload().map(<[u8]>::to_vec),
        headers,
    }
}
