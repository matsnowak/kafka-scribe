//! Writing to a topic as a [`RecordSink`].
//!
//! Records are queued in the order they arrive and the producer is idempotent,
//! so each partition receives them in capture order even when a batch is
//! retried.

use std::time::Duration;

use anyhow::bail;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header as KafkaHeader, OwnedHeaders};
use rdkafka::producer::future_producer::OwnedDeliveryResult;
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer, PurgeConfig};

use super::{describe, ClientOptions, QuietContext};
use crate::replay::{DeliveryReport, OutgoingRecord, RecordSink};

/// Upper bound on records awaiting acknowledgement, which bounds memory when
/// the input is read faster than the cluster accepts it.
const MAX_IN_FLIGHT: usize = 10_000;

/// How long to wait before retrying when librdkafka's queue is full.
const QUEUE_FULL_BACKOFF: Duration = Duration::from_millis(20);

/// A topic that replayed records are produced to.
pub struct KafkaSink {
    producer: FutureProducer<QuietContext>,
    topic: String,
    partition_count: i32,
    in_flight: FuturesUnordered<DeliveryFuture>,
    report: DeliveryReport,
    /// Set once undelivered records have been dropped, after which nothing
    /// more is queued.
    gave_up: bool,
}

impl KafkaSink {
    /// Connects and checks that the target topic exists.
    ///
    /// The topic is never created implicitly: replaying into a misspelt topic
    /// is an error, not a new topic.
    pub fn connect(client: &ClientOptions, topic: &str) -> anyhow::Result<Self> {
        let context = QuietContext::default();
        let producer: FutureProducer<QuietContext> = client
            .config(
                &[
                    ("enable.idempotence", "true"),
                    // Without this an idempotent producer recovers from a
                    // refused batch by sending the later ones again, which
                    // leaves a gap in the partition. With it the producer
                    // stops instead.
                    ("enable.gapless.guarantee", "true"),
                    // The Java client's default, so `--partition key` lands
                    // records where a JVM producer would.
                    ("partitioner", "murmur2_random"),
                ],
                // Replaying into a misspelt topic must not create it, and the
                // metadata lookup below is enough to do so.
                &[("allow.auto.create.topics", "false")],
            )
            .create_with_context(context.clone())
            .map_err(|e| describe(&e).context("creating the Kafka producer"))?;

        let metadata = match producer
            .client()
            .fetch_metadata(Some(topic), client.timeout)
        {
            Ok(metadata) => metadata,
            Err(error) => {
                // Closing the client delivers its pending error notices, and
                // those say why the cluster could not be reached.
                drop(producer);
                return Err(context.unreachable(&client.brokers, &error));
            }
        };
        context.mark_connected();
        let found = metadata.topics().iter().find(|t| t.name() == topic);
        if let Some(error) = found.and_then(|t| t.error()) {
            let code = RDKafkaErrorCode::from(error);
            if code != RDKafkaErrorCode::UnknownTopicOrPartition {
                bail!("cannot use topic `{topic}` on {}: {code}", client.brokers);
            }
        }
        let partition_count = found
            .filter(|t| t.error().is_none())
            .map(|t| t.partitions().len())
            .unwrap_or(0);
        if partition_count == 0 {
            bail!(
                "topic `{topic}` does not exist on {}; create it first",
                client.brokers
            );
        }

        Ok(Self {
            producer,
            topic: topic.to_owned(),
            partition_count: i32::try_from(partition_count).unwrap_or(i32::MAX),
            in_flight: FuturesUnordered::new(),
            report: DeliveryReport::default(),
            gave_up: false,
        })
    }

    /// Number of partitions of the target topic.
    pub fn partition_count(&self) -> i32 {
        self.partition_count
    }

    fn tally(&mut self, result: Result<OwnedDeliveryResult, futures::channel::oneshot::Canceled>) {
        let error = match result {
            Ok(Ok(_)) => {
                self.report.delivered += 1;
                return;
            }
            Ok(Err((error, _message))) => error.to_string(),
            Err(_) => "the producer shut down before the delivery was confirmed".to_owned(),
        };
        self.report.failed += 1;
        self.report.first_error.get_or_insert(error);
        // Drop what is still queued as soon as the first failure is known:
        // waiting for the caller to ask would let later records through.
        self.give_up();
    }

    /// Fails every record still queued or in flight; their delivery futures
    /// then resolve at once.
    fn give_up(&mut self) {
        if !self.gave_up {
            self.gave_up = true;
            self.producer
                .purge(PurgeConfig::default().queue().inflight());
        }
    }
}

impl RecordSink for KafkaSink {
    async fn send(&mut self, record: OutgoingRecord) -> anyhow::Result<()> {
        if let Some(partition) = record.partition {
            if !(0..self.partition_count).contains(&partition) {
                bail!(
                    "the record belongs to partition {partition}, but topic `{}` has only {} \
                     (pass `--partition key` to repartition by key)",
                    self.topic,
                    self.partition_count
                );
            }
        }

        while self.in_flight.len() >= MAX_IN_FLIGHT {
            if let Some(result) = self.in_flight.next().await {
                self.tally(result);
            }
        }
        if self.gave_up {
            // An earlier record failed, so this one must not follow it.
            self.report.failed += 1;
            return Ok(());
        }

        let mut headers = OwnedHeaders::new_with_capacity(record.headers.len());
        for header in &record.headers {
            headers = headers.insert(KafkaHeader {
                key: &header.key,
                value: header.value.as_deref(),
            });
        }
        let mut message: FutureRecord<'_, [u8], [u8]> =
            FutureRecord::to(&self.topic).headers(headers);
        if let Some(key) = &record.key {
            message = message.key(key);
        }
        if let Some(value) = &record.value {
            message = message.payload(value);
        }
        if let Some(partition) = record.partition {
            message = message.partition(partition);
        }
        if let Some(timestamp) = record.timestamp {
            message = message.timestamp(timestamp);
        }

        loop {
            match self.producer.send_result(message) {
                Ok(delivery) => {
                    self.in_flight.push(delivery);
                    return Ok(());
                }
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned)) => {
                    message = returned;
                    tokio::time::sleep(QUEUE_FULL_BACKOFF).await;
                }
                Err((error, _)) => {
                    // Once the producer has failed for good (refused by the
                    // broker, say), every send is rejected with a bare
                    // "fatal error". The reason is kept on the client.
                    let cause = match self.producer.client().fatal_error() {
                        Some((_code, reason)) => reason,
                        None => error.to_string(),
                    };
                    bail!("producing to topic `{}`: {cause}", self.topic);
                }
            }
        }
    }

    fn abort(&mut self) {
        self.give_up();
    }

    fn progress(&mut self) -> DeliveryReport {
        while let Some(Some(result)) = self.in_flight.next().now_or_never() {
            self.tally(result);
        }
        self.report.clone()
    }

    async fn finish(&mut self) -> anyhow::Result<DeliveryReport> {
        while let Some(result) = self.in_flight.next().await {
            self.tally(result);
        }
        // An idempotent producer that is refused (no permission to write, say)
        // fails its queued records with "purged in queue", which says nothing
        // about why. The cause is the producer's fatal error.
        if self.report.failed > 0 {
            if let Some((_code, reason)) = self.producer.client().fatal_error() {
                self.report.first_error = Some(reason);
            }
        }
        Ok(self.report.clone())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use rdkafka::mocking::MockCluster;
    use rdkafka::producer::DefaultProducerContext;
    use tokio::time::timeout;

    const TOPIC: &str = "orders";
    /// Long enough for the mock cluster to do anything it is going to do.
    const SETTLED: Duration = Duration::from_secs(30);
    /// How long a `send` that should be waiting is watched.
    const WATCHED: Duration = Duration::from_millis(300);

    /// A broker inside this process, with one topic of `partitions` partitions.
    fn cluster(partitions: i32) -> MockCluster<'static, DefaultProducerContext> {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic(TOPIC, partitions, 1).unwrap();
        cluster
    }

    fn connect(
        cluster: &MockCluster<'static, DefaultProducerContext>,
        properties: &[(&str, &str)],
    ) -> KafkaSink {
        let client = ClientOptions {
            brokers: cluster.bootstrap_servers(),
            properties: properties
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
            timeout: Duration::from_secs(10),
        };
        KafkaSink::connect(&client, TOPIC).unwrap()
    }

    fn record(partition: Option<i32>) -> OutgoingRecord {
        OutgoingRecord {
            partition,
            timestamp: None,
            key: None,
            value: Some(b"v".to_vec()),
            headers: Vec::new(),
        }
    }

    #[tokio::test]
    async fn a_partition_the_topic_does_not_have_is_refused_before_anything_is_queued() {
        let cluster = cluster(2);
        let mut sink = connect(&cluster, &[]);
        assert_eq!(sink.partition_count(), 2);

        for outside in [2, i32::MAX, -1] {
            let error = sink.send(record(Some(outside))).await.unwrap_err();
            let message = error.to_string();
            assert!(
                message.contains(&format!("partition {outside}"))
                    && message.contains("`orders` has only 2")
                    && message.contains("--partition key"),
                "{message}"
            );
        }
        assert_eq!(sink.in_flight.len(), 0);

        // Both ends of the range, and a record left to the partitioner.
        for inside in [Some(0), Some(1), None] {
            sink.send(record(inside)).await.unwrap();
        }
        let report = timeout(SETTLED, sink.finish()).await.unwrap().unwrap();
        assert_eq!(
            report,
            DeliveryReport {
                delivered: 3,
                ..DeliveryReport::default()
            }
        );
    }

    #[tokio::test]
    async fn a_full_client_queue_is_waited_out_and_loses_nothing() {
        let cluster = cluster(1);
        // The client library itself holds one record at a time.
        let mut sink = connect(&cluster, &[("queue.buffering.max.messages", "1")]);

        // Nothing leaves the queue while the broker is away.
        cluster.broker_down(1).unwrap();
        sink.send(record(Some(0))).await.unwrap();
        {
            let second = sink.send(record(Some(0)));
            tokio::pin!(second);
            assert!(
                timeout(WATCHED, &mut second).await.is_err(),
                "the queue is full, so the second record has to wait"
            );
            cluster.broker_up(1).unwrap();
            timeout(SETTLED, second).await.unwrap().unwrap();
        }

        let report = timeout(SETTLED, sink.finish()).await.unwrap().unwrap();
        assert_eq!(
            report,
            DeliveryReport {
                delivered: 2,
                ..DeliveryReport::default()
            }
        );
    }

    #[tokio::test]
    async fn records_awaiting_acknowledgement_are_bounded() {
        let cluster = cluster(1);
        let mut sink = connect(&cluster, &[]);

        // Nothing is acknowledged while the broker is away.
        cluster.broker_down(1).unwrap();
        for _ in 0..MAX_IN_FLIGHT {
            sink.send(record(Some(0))).await.unwrap();
        }
        assert_eq!(sink.in_flight.len(), MAX_IN_FLIGHT);
        {
            let one_more = sink.send(record(Some(0)));
            tokio::pin!(one_more);
            assert!(
                timeout(WATCHED, &mut one_more).await.is_err(),
                "a record over the bound has to wait for an acknowledgement"
            );
            cluster.broker_up(1).unwrap();
            timeout(SETTLED, one_more).await.unwrap().unwrap();
        }
        assert!(sink.in_flight.len() <= MAX_IN_FLIGHT);

        let report = timeout(SETTLED, sink.finish()).await.unwrap().unwrap();
        assert_eq!(
            report,
            DeliveryReport {
                delivered: MAX_IN_FLIGHT as u64 + 1,
                ..DeliveryReport::default()
            }
        );
    }
}
