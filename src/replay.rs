//! Replay: read a JSON Lines capture and hand its records to a sink.
//!
//! This module knows nothing about Kafka. It decodes lines, decides the
//! partition and timestamp each record is sent with, paces the stream, and
//! hands [`OutgoingRecord`]s to a [`RecordSink`]. The Kafka side lives in
//! [`crate::kafka::sink`].

use std::future::Future;
use std::time::{Duration, SystemTime};

use anyhow::Context;
use tokio::io::{AsyncBufRead, AsyncBufReadExt};
use tokio::time::Instant;

use crate::position::epoch_millis;
use crate::record::{Header, Record};

/// A record on its way to a topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutgoingRecord {
    /// Target partition, or `None` to let the sink partition by key.
    pub partition: Option<i32>,
    /// Timestamp to stamp on the message, or `None` for the time of sending.
    pub timestamp: Option<i64>,
    /// Message key.
    pub key: Option<Vec<u8>>,
    /// Message value.
    pub value: Option<Vec<u8>>,
    /// Message headers, in order.
    pub headers: Vec<Header>,
}

/// What became of the records handed to a sink.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeliveryReport {
    /// Records the destination acknowledged.
    pub delivered: u64,
    /// Records the destination rejected or that timed out.
    pub failed: u64,
    /// The first failure, for the error message.
    pub first_error: Option<String>,
}

/// A destination for replayed records.
pub trait RecordSink {
    /// Queues one record. Records must reach a given partition in the order
    /// they were queued.
    fn send(&mut self, record: OutgoingRecord) -> impl Future<Output = anyhow::Result<()>>;

    /// Deliveries confirmed or failed so far, without waiting.
    fn progress(&mut self) -> DeliveryReport;

    /// Gives up on records that have not been delivered yet, so that
    /// [`finish`](Self::finish) returns promptly. They count as failed.
    fn abort(&mut self);

    /// Waits for every queued record to be acknowledged or to fail.
    fn finish(&mut self) -> impl Future<Output = anyhow::Result<DeliveryReport>>;
}

/// A sink that accepts every record and sends nothing, for `--dry-run`.
#[derive(Debug, Default)]
pub struct DryRunSink {
    accepted: u64,
}

impl RecordSink for DryRunSink {
    async fn send(&mut self, _record: OutgoingRecord) -> anyhow::Result<()> {
        self.accepted += 1;
        Ok(())
    }

    fn progress(&mut self) -> DeliveryReport {
        DeliveryReport {
            delivered: self.accepted,
            ..DeliveryReport::default()
        }
    }

    fn abort(&mut self) {}

    async fn finish(&mut self) -> anyhow::Result<DeliveryReport> {
        Ok(self.progress())
    }
}

/// How fast records are sent.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Pace {
    /// As fast as the sink accepts them.
    Max,
    /// A fixed number of records per second.
    Rate(f64),
    /// The original spacing between record timestamps, divided by this factor:
    /// `1.0` is real time, `10.0` is ten times faster. A record with no
    /// timestamp, or a recorded 0 (which librdkafka reads as "not set"), is
    /// sent without waiting.
    Speed(f64),
}

/// Which partition a replayed record goes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Partitioning {
    /// The partition recorded in the capture; by key when the line has none.
    #[default]
    Original,
    /// Chosen by the sink from the key.
    Key,
}

/// Which timestamp a replayed record carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Timestamps {
    /// The timestamp recorded in the capture.
    #[default]
    Original,
    /// The time of sending.
    Now,
    /// The recorded timestamps moved in time: the first record that has one is
    /// stamped with the time the replay starts, and every later record keeps
    /// its recorded distance from that first one. The distance holds whatever
    /// the sending speed, so a fast replay is stamped ahead of the clock. A
    /// recorded 0, which Kafka clients read as "not set", counts as none.
    Shift,
}

/// Works out the timestamp of each record for [`Timestamps::Shift`].
struct TimeShift {
    /// Milliseconds since the Unix epoch when the replay started.
    origin_ms: i64,
    /// The recorded timestamp of the first record that had a usable one.
    first: Option<i64>,
}

impl TimeShift {
    fn new(origin_ms: i64) -> Self {
        Self {
            origin_ms,
            first: None,
        }
    }

    /// The timestamp to send for a record recorded with `recorded`. Records
    /// without one, and records recorded with 0, are sent without one and are
    /// never the first. Sums saturate, so no input panics or wraps.
    fn stamp(&mut self, recorded: Option<i64>) -> Option<i64> {
        let recorded = recorded.filter(|&ms| ms != 0)?;
        let first = *self.first.get_or_insert(recorded);
        Some(
            self.origin_ms
                .saturating_add(recorded.saturating_sub(first)),
        )
    }
}

/// How to replay a capture.
#[derive(Debug, Clone)]
pub struct ReplayOptions {
    /// Sending speed.
    pub pace: Pace,
    /// Partition selection.
    pub partitioning: Partitioning,
    /// Timestamp selection.
    pub timestamps: Timestamps,
    /// Headers appended to every record.
    pub add_headers: Vec<Header>,
    /// Stop after this many records.
    pub count: Option<u64>,
}

impl Default for ReplayOptions {
    fn default() -> Self {
        Self {
            pace: Pace::Max,
            partitioning: Partitioning::default(),
            timestamps: Timestamps::default(),
            add_headers: Vec::new(),
            count: None,
        }
    }
}

/// Why a replay ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayEnd {
    /// Every line of the input was sent.
    InputExhausted,
    /// The `count` limit was reached.
    CountReached,
    /// The shutdown signal fired.
    Interrupted,
    /// The sink reported a failed delivery, so reading stopped.
    DeliveryFailed,
}

/// The outcome of a replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplaySummary {
    /// Records handed to the sink.
    pub sent: u64,
    /// What the sink reported once everything was flushed.
    pub report: DeliveryReport,
    /// Why the replay ended.
    pub end: ReplayEnd,
    /// Wall-clock duration.
    pub elapsed: Duration,
}

/// How long an interrupted replay waits for records already queued before
/// giving up on them.
const INTERRUPT_GRACE: Duration = Duration::from_secs(5);

/// Sends every record in `input` to `sink`.
///
/// Blank lines are skipped. A line that does not decode aborts the replay with
/// an error naming the line; records before it have already been sent and are
/// flushed. Reading stops at the first failed delivery, and the sink is told
/// to drop what it has not delivered yet, so that a failure is not followed by
/// later records. A failure is looked for before each record is sent, while
/// a paced replay waits for the next one to be due, and while the input has
/// no line to give.
pub async fn replay<R, S>(
    input: R,
    sink: &mut S,
    options: &ReplayOptions,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<ReplaySummary>
where
    R: AsyncBufRead + Unpin,
    S: RecordSink,
{
    let started = Instant::now();
    let mut shift = TimeShift::new(epoch_millis(SystemTime::now()));
    let mut lines = input.lines();
    let mut line_number = 0u64;
    let mut sent = 0u64;
    let mut pacer = Pacer::new(options.pace, started);
    tokio::pin!(shutdown);

    let outcome: anyhow::Result<ReplayEnd> = async {
        loop {
            if options.count.is_some_and(|limit| sent >= limit) {
                return Ok(ReplayEnd::CountReached);
            }
            // The next line may be a long time coming when the input is a
            // pipe. A delivery that fails meanwhile must not wait for it.
            let line = loop {
                tokio::select! {
                    biased;
                    () = &mut shutdown => return Ok(ReplayEnd::Interrupted),
                    line = lines.next_line() => break line.context("reading input")?,
                    () = tokio::time::sleep(FAILURE_CHECK_INTERVAL) => {
                        if sink.progress().failed > 0 {
                            return Ok(ReplayEnd::DeliveryFailed);
                        }
                    }
                }
            };
            let Some(line) = line else {
                return Ok(ReplayEnd::InputExhausted);
            };
            line_number += 1;
            if line.trim().is_empty() {
                continue;
            }
            let record = Record::from_json_line(&line)
                .with_context(|| format!("line {line_number} is not a capture record"))?;

            // A record is due only while every earlier one is still on its
            // way or delivered: a paced replay may wait here for a long time.
            tokio::select! {
                biased;
                () = &mut shutdown => return Ok(ReplayEnd::Interrupted),
                failed = due_or_failed(&mut pacer, sink, record.timestamp, sent) => {
                    if failed {
                        return Ok(ReplayEnd::DeliveryFailed);
                    }
                }
            }

            // A sink may wait for room before accepting a record. Dropping
            // that wait on interrupt loses only the record being handed over.
            tokio::select! {
                biased;
                () = &mut shutdown => return Ok(ReplayEnd::Interrupted),
                queued = sink.send(outgoing(record, options, &mut shift)) => queued
                    .with_context(|| format!("sending the record on line {line_number}"))?,
            }
            sent += 1;

            if sink.progress().failed > 0 {
                return Ok(ReplayEnd::DeliveryFailed);
            }
        }
    }
    .await;

    // Whatever stopped the loop, settle the records already queued.
    let mut interrupted = matches!(outcome, Ok(ReplayEnd::Interrupted));
    if matches!(outcome, Ok(ReplayEnd::DeliveryFailed)) {
        sink.abort();
    }
    let settled = if interrupted {
        tokio::time::timeout(INTERRUPT_GRACE, sink.finish())
            .await
            .ok()
    } else {
        tokio::select! {
            biased;
            report = sink.finish() => Some(report),
            () = &mut shutdown => {
                interrupted = true;
                None
            }
        }
    };
    let report = match settled {
        Some(report) => report,
        None => {
            sink.abort();
            sink.finish().await
        }
    };

    let end = match outcome {
        Ok(end) => end,
        // The error ends the replay, but say what happened to earlier records.
        Err(error) => {
            return Err(match report {
                Ok(report) => error.context(format!(
                    "replay stopped after {} delivered and {} failed",
                    report.delivered, report.failed
                )),
                Err(_) => error,
            });
        }
    };
    let report = report?;
    let end = if report.failed > 0 && !interrupted {
        ReplayEnd::DeliveryFailed
    } else if interrupted {
        ReplayEnd::Interrupted
    } else {
        end
    };
    Ok(ReplaySummary {
        sent,
        report,
        end,
        elapsed: started.elapsed(),
    })
}

/// How often a replay that is waiting to send looks for a failed delivery.
const FAILURE_CHECK_INTERVAL: Duration = Duration::from_millis(100);

/// Waits until the `index`-th record is due. Returns `true` at once, or as
/// soon as it is noticed during the wait, when a delivery has failed.
async fn due_or_failed<S: RecordSink>(
    pacer: &mut Pacer,
    sink: &mut S,
    timestamp: Option<i64>,
    index: u64,
) -> bool {
    let due = pacer.wait(timestamp, index);
    tokio::pin!(due);
    loop {
        if sink.progress().failed > 0 {
            return true;
        }
        tokio::select! {
            biased;
            () = &mut due => return false,
            () = tokio::time::sleep(FAILURE_CHECK_INTERVAL) => {}
        }
    }
}

fn outgoing(record: Record, options: &ReplayOptions, shift: &mut TimeShift) -> OutgoingRecord {
    let mut headers = record.headers;
    headers.extend(options.add_headers.iter().cloned());
    OutgoingRecord {
        partition: match options.partitioning {
            Partitioning::Original => record.partition,
            Partitioning::Key => None,
        },
        timestamp: match options.timestamps {
            Timestamps::Original => record.timestamp,
            Timestamps::Now => None,
            Timestamps::Shift => shift.stamp(record.timestamp),
        },
        key: record.key,
        value: record.value,
        headers,
    }
}

/// Decides when each record may be sent.
struct Pacer {
    pace: Pace,
    started: Instant,
    /// Timestamp of the first record that has a usable one (not missing, not
    /// 0), the origin of the timeline.
    first_timestamp: Option<i64>,
}

impl Pacer {
    fn new(pace: Pace, started: Instant) -> Self {
        Self {
            pace,
            started,
            first_timestamp: None,
        }
    }

    /// Sleeps until the record with this timestamp, the `index`-th to be sent,
    /// is due. Never sleeps for records that are already late.
    async fn wait(&mut self, timestamp: Option<i64>, index: u64) {
        let seconds = match self.pace {
            Pace::Max => return,
            Pace::Rate(per_second) => index as f64 / per_second,
            Pace::Speed(factor) => {
                // A recorded 0 means "not set", so it is no point on the
                // timeline: it is sent at once and never becomes the origin.
                let Some(timestamp) = timestamp.filter(|&ms| ms != 0) else {
                    return;
                };
                let first = *self.first_timestamp.get_or_insert(timestamp);
                timestamp.saturating_sub(first).max(0) as f64 / 1000.0 / factor
            }
        };
        // Absurd inputs (a rate near zero, a timestamp centuries ahead) must
        // wait a long time, not overflow.
        let offset = Duration::try_from_secs_f64(seconds)
            .unwrap_or(MAX_WAIT)
            .min(MAX_WAIT);
        tokio::time::sleep_until(self.started + offset).await;
    }
}

/// The longest a paced replay will wait for one record.
const MAX_WAIT: Duration = Duration::from_secs(365 * 24 * 60 * 60);

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::future::pending;

    /// Records what it is sent and when; optionally fails one delivery.
    #[derive(Default)]
    struct MemorySink {
        sent: Vec<(Duration, OutgoingRecord)>,
        fail_at: Option<usize>,
        /// A delivery fails this long after the first record was sent.
        fail_after: Option<Duration>,
        finished: bool,
        aborted: bool,
        started: Option<Instant>,
    }

    impl RecordSink for MemorySink {
        async fn send(&mut self, record: OutgoingRecord) -> anyhow::Result<()> {
            let started = *self.started.get_or_insert_with(Instant::now);
            self.sent.push((started.elapsed(), record));
            Ok(())
        }

        fn progress(&mut self) -> DeliveryReport {
            let late = self
                .fail_after
                .zip(self.started)
                .is_some_and(|(after, started)| started.elapsed() >= after);
            let failed = late || self.fail_at.is_some_and(|at| self.sent.len() > at);
            DeliveryReport {
                delivered: self.sent.len() as u64 - u64::from(failed),
                failed: u64::from(failed),
                first_error: failed.then(|| "unknown partition".to_owned()),
            }
        }

        fn abort(&mut self) {
            self.aborted = true;
        }

        async fn finish(&mut self) -> anyhow::Result<DeliveryReport> {
            self.finished = true;
            Ok(self.progress())
        }
    }

    fn line(partition: i32, offset: i64, timestamp: i64) -> String {
        Record {
            topic: Some("orders".into()),
            partition: Some(partition),
            offset: Some(offset),
            timestamp: Some(timestamp),
            key: Some(format!("k{offset}").into_bytes()),
            value: Some(format!("v{offset}").into_bytes()),
            headers: vec![Header::text("trace", "abc")],
        }
        .to_json_line()
    }

    fn input(lines: &[String]) -> std::io::Cursor<Vec<u8>> {
        std::io::Cursor::new(lines.join("\n").into_bytes())
    }

    #[tokio::test]
    async fn preserves_partition_timestamp_key_value_and_headers_by_default() {
        let mut sink = MemorySink::default();
        let summary = replay(
            input(&[line(2, 7, 1_000)]),
            &mut sink,
            &ReplayOptions::default(),
            pending(),
        )
        .await
        .unwrap();

        assert_eq!(summary.end, ReplayEnd::InputExhausted);
        assert_eq!(summary.sent, 1);
        assert!(sink.finished);
        assert_eq!(
            sink.sent[0].1,
            OutgoingRecord {
                partition: Some(2),
                timestamp: Some(1_000),
                key: Some(b"k7".to_vec()),
                value: Some(b"v7".to_vec()),
                headers: vec![Header::text("trace", "abc")],
            }
        );
    }

    #[tokio::test]
    async fn key_partitioning_and_now_timestamps_drop_the_recorded_ones() {
        let mut sink = MemorySink::default();
        let options = ReplayOptions {
            partitioning: Partitioning::Key,
            timestamps: Timestamps::Now,
            add_headers: vec![Header::text("replayed", "true")],
            ..ReplayOptions::default()
        };
        replay(input(&[line(2, 7, 1_000)]), &mut sink, &options, pending())
            .await
            .unwrap();

        let record = &sink.sent[0].1;
        assert_eq!(record.partition, None);
        assert_eq!(record.timestamp, None);
        assert_eq!(
            record.headers,
            vec![
                Header::text("trace", "abc"),
                Header::text("replayed", "true")
            ]
        );
    }

    #[tokio::test]
    async fn blank_lines_are_skipped_and_count_is_honoured() {
        let mut sink = MemorySink::default();
        let options = ReplayOptions {
            count: Some(2),
            ..ReplayOptions::default()
        };
        let lines = [
            line(0, 0, 1),
            String::new(),
            "   ".to_owned(),
            line(0, 1, 2),
            line(0, 2, 3),
        ];
        let summary = replay(input(&lines), &mut sink, &options, pending())
            .await
            .unwrap();

        assert_eq!(summary.end, ReplayEnd::CountReached);
        assert_eq!(summary.sent, 2);
    }

    #[tokio::test]
    async fn a_bad_line_is_reported_by_number_after_flushing_earlier_records() {
        let mut sink = MemorySink::default();
        let lines = [line(0, 0, 1), "{not json".to_owned(), line(0, 2, 3)];
        let err = replay(
            input(&lines),
            &mut sink,
            &ReplayOptions::default(),
            pending(),
        )
        .await
        .unwrap_err();

        let message = format!("{err:#}");
        assert!(message.contains("line 2"), "{message}");
        assert!(
            message.contains("after 1 delivered and 0 failed"),
            "{message}"
        );
        assert_eq!(sink.sent.len(), 1);
        assert!(
            sink.finished,
            "queued records must be flushed before failing"
        );
    }

    #[tokio::test]
    async fn reading_stops_at_the_first_failed_delivery() {
        let mut sink = MemorySink {
            fail_at: Some(1),
            ..MemorySink::default()
        };
        let lines: Vec<_> = (0..10).map(|i| line(0, i, i)).collect();
        let summary = replay(
            input(&lines),
            &mut sink,
            &ReplayOptions::default(),
            pending(),
        )
        .await
        .unwrap();

        assert_eq!(summary.end, ReplayEnd::DeliveryFailed);
        assert!(
            sink.aborted,
            "undelivered records must be dropped after a failure"
        );
        assert_eq!(summary.sent, 2);
        assert_eq!(summary.report.failed, 1);
        assert_eq!(
            summary.report.first_error.as_deref(),
            Some("unknown partition")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_while_waiting_for_the_next_record_stops_the_replay() {
        // One record every ten seconds; the first delivery fails after one.
        let mut sink = MemorySink {
            fail_after: Some(Duration::from_secs(1)),
            ..MemorySink::default()
        };
        let options = ReplayOptions {
            pace: Pace::Rate(0.1),
            ..ReplayOptions::default()
        };
        let lines: Vec<_> = (0..3).map(|i| line(0, i, i)).collect();
        let summary = replay(input(&lines), &mut sink, &options, pending())
            .await
            .unwrap();

        assert_eq!(summary.end, ReplayEnd::DeliveryFailed);
        assert_eq!(summary.sent, 1, "the second record must not be sent");
        assert!(sink.aborted);
        assert!(
            summary.elapsed < Duration::from_secs(2),
            "the failure must be noticed during the wait, not after it: {:?}",
            summary.elapsed
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_while_the_input_is_idle_stops_the_replay() {
        use tokio::io::AsyncWriteExt;

        // A pipe that delivers one record and then stays open and silent.
        let (mut writer, reader) = tokio::io::duplex(1024);
        let first = format!("{}\n", line(0, 0, 0));
        writer.write_all(first.as_bytes()).await.unwrap();
        let mut sink = MemorySink {
            fail_after: Some(Duration::from_secs(1)),
            ..MemorySink::default()
        };

        let summary = replay(
            tokio::io::BufReader::new(reader),
            &mut sink,
            &ReplayOptions::default(),
            pending(),
        )
        .await
        .unwrap();

        assert_eq!(summary.end, ReplayEnd::DeliveryFailed);
        assert_eq!(summary.sent, 1);
        assert!(sink.aborted);
        assert!(
            summary.elapsed < Duration::from_secs(2),
            "the failure must be noticed without another line: {:?}",
            summary.elapsed
        );
        drop(writer);
    }

    #[tokio::test(start_paused = true)]
    async fn speed_keeps_the_original_spacing_scaled() {
        let mut sink = MemorySink::default();
        let options = ReplayOptions {
            pace: Pace::Speed(10.0),
            ..ReplayOptions::default()
        };
        // 0s, 1s, 5s apart in the capture; one late record in between.
        let lines = [
            line(0, 0, 10_000),
            line(0, 1, 11_000),
            line(1, 0, 9_000),
            line(0, 2, 15_000),
        ];
        replay(input(&lines), &mut sink, &options, pending())
            .await
            .unwrap();

        let at: Vec<_> = sink.sent.iter().map(|(t, _)| t.as_millis()).collect();
        assert_eq!(at, vec![0, 100, 100, 500]);
    }

    /// A recorded 0 means "not set" (docs/format.md), so it is no point on the
    /// timeline: as the first timestamp it must not become the origin, or the
    /// next record would wait for its whole epoch value.
    #[tokio::test(start_paused = true)]
    async fn speed_does_not_anchor_the_timeline_on_a_recorded_zero() {
        const T: i64 = 1_700_000_000_000;
        let mut sink = MemorySink::default();
        let options = ReplayOptions {
            pace: Pace::Speed(10.0),
            ..ReplayOptions::default()
        };
        // The zeros go out at once; the first real timestamp is the origin,
        // and the record 10 s after it is due 1 s into the replay. Two zeros,
        // so that a fix which skips only the very first record fails here.
        let lines = [
            line(0, 0, 0),
            line(0, 1, 0),
            line(0, 2, T),
            line(0, 3, T + 10_000),
        ];
        // Bounded, so that a replay held for days fails here instead of
        // spinning through virtual time for minutes.
        let finished = tokio::time::timeout(
            Duration::from_secs(5),
            replay(input(&lines), &mut sink, &options, pending()),
        )
        .await;
        assert!(
            finished.is_ok(),
            "a recorded 0 must not hold the next record back"
        );
        finished.unwrap().unwrap();

        let at: Vec<_> = sink.sent.iter().map(|(t, _)| t.as_millis()).collect();
        assert_eq!(at, vec![0, 0, 0, 1_000]);
    }

    /// A 0 after the origin is sent at once and moves nothing.
    #[tokio::test(start_paused = true)]
    async fn speed_sends_a_recorded_zero_after_the_origin_without_waiting() {
        const T: i64 = 1_700_000_000_000;
        let mut sink = MemorySink::default();
        let options = ReplayOptions {
            pace: Pace::Speed(10.0),
            ..ReplayOptions::default()
        };
        let lines = [line(0, 0, T), line(0, 1, 0), line(0, 2, T + 10_000)];
        let finished = tokio::time::timeout(
            Duration::from_secs(5),
            replay(input(&lines), &mut sink, &options, pending()),
        )
        .await;
        assert!(
            finished.is_ok(),
            "a recorded 0 must not hold the next record back"
        );
        finished.unwrap().unwrap();

        let at: Vec<_> = sink.sent.iter().map(|(t, _)| t.as_millis()).collect();
        assert_eq!(at, vec![0, 0, 1_000]);
    }

    #[tokio::test(start_paused = true)]
    async fn rate_spaces_records_evenly() {
        let mut sink = MemorySink::default();
        let options = ReplayOptions {
            pace: Pace::Rate(4.0),
            ..ReplayOptions::default()
        };
        let lines: Vec<_> = (0..4).map(|i| line(0, i, 0)).collect();
        let summary = replay(input(&lines), &mut sink, &options, pending())
            .await
            .unwrap();

        let at: Vec<_> = sink.sent.iter().map(|(t, _)| t.as_millis()).collect();
        assert_eq!(at, vec![0, 250, 500, 750]);
        assert_eq!(summary.elapsed, Duration::from_millis(750));
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_interrupts_a_paced_replay_and_flushes() {
        let mut sink = MemorySink::default();
        let options = ReplayOptions {
            pace: Pace::Rate(1.0),
            ..ReplayOptions::default()
        };
        let lines: Vec<_> = (0..100).map(|i| line(0, i, 0)).collect();
        let shutdown = tokio::time::sleep(Duration::from_millis(2_500));
        let summary = replay(input(&lines), &mut sink, &options, shutdown)
            .await
            .unwrap();

        assert_eq!(summary.end, ReplayEnd::Interrupted);
        assert_eq!(summary.sent, 3); // sent at 0s, 1s and 2s
        assert!(sink.finished);
    }
    #[tokio::test(start_paused = true)]
    async fn extreme_pacing_waits_instead_of_panicking() {
        for pace in [Pace::Rate(1e-20), Pace::Speed(1e-9)] {
            let mut sink = MemorySink::default();
            let options = ReplayOptions {
                pace,
                ..ReplayOptions::default()
            };
            // The origin is 1, not 0: a recorded 0 is not a point on the
            // timeline, so it could not be the origin the second record
            // is measured from.
            let lines = [line(0, 0, 1), line(0, 1, i64::MAX)];
            let shutdown = tokio::time::sleep(Duration::from_secs(60));
            let summary = replay(input(&lines), &mut sink, &options, shutdown)
                .await
                .unwrap();
            assert_eq!(summary.end, ReplayEnd::Interrupted);
            assert_eq!(summary.sent, 1);
        }
    }

    /// A sink whose queued records never settle, like a cluster that stopped
    /// answering.
    #[derive(Default)]
    struct StuckSink {
        queued: u64,
        aborted: bool,
    }

    impl RecordSink for StuckSink {
        async fn send(&mut self, _record: OutgoingRecord) -> anyhow::Result<()> {
            self.queued += 1;
            Ok(())
        }

        fn progress(&mut self) -> DeliveryReport {
            DeliveryReport::default()
        }

        fn abort(&mut self) {
            self.aborted = true;
        }

        async fn finish(&mut self) -> anyhow::Result<DeliveryReport> {
            if !self.aborted {
                pending::<()>().await;
            }
            Ok(DeliveryReport {
                failed: self.queued,
                first_error: Some("purged".to_owned()),
                ..DeliveryReport::default()
            })
        }
    }

    /// Fails the second record it is handed.
    #[derive(Default)]
    struct RefusingSink {
        sent: u64,
    }

    impl RecordSink for RefusingSink {
        async fn send(&mut self, _record: OutgoingRecord) -> anyhow::Result<()> {
            self.sent += 1;
            if self.sent == 2 {
                anyhow::bail!("queue is full");
            }
            Ok(())
        }

        fn progress(&mut self) -> DeliveryReport {
            DeliveryReport {
                delivered: 1,
                ..DeliveryReport::default()
            }
        }

        fn abort(&mut self) {}

        async fn finish(&mut self) -> anyhow::Result<DeliveryReport> {
            Ok(self.progress())
        }
    }

    #[tokio::test]
    async fn a_send_that_fails_names_the_line_and_what_was_delivered_before() {
        let lines: Vec<_> = (0..3).map(|i| line(0, i, i)).collect();
        let err = replay(
            input(&lines),
            &mut RefusingSink::default(),
            &ReplayOptions::default(),
            pending(),
        )
        .await
        .unwrap_err();

        let message = format!("{err:#}");
        assert!(
            message.contains("sending the record on line 2"),
            "{message}"
        );
        assert!(message.contains("queue is full"), "{message}");
        assert!(
            message.contains("replay stopped after 1 delivered and 0 failed"),
            "{message}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_interrupted_replay_waits_the_grace_period_for_a_sink_that_never_settles() {
        let mut sink = StuckSink::default();
        let options = ReplayOptions {
            pace: Pace::Rate(1.0),
            ..ReplayOptions::default()
        };
        let lines: Vec<_> = (0..10).map(|i| line(0, i, 0)).collect();
        // Interrupt while the replay waits for the third record, so the loop
        // ends as interrupted and the grace period applies to finish().
        let interrupt_at = Duration::from_millis(1_500);
        let summary = replay(
            input(&lines),
            &mut sink,
            &options,
            tokio::time::sleep(interrupt_at),
        )
        .await
        .unwrap();

        assert_eq!(summary.end, ReplayEnd::Interrupted);
        assert!(sink.aborted);
        assert_eq!(summary.sent, 2);
        assert_eq!(summary.elapsed, interrupt_at + INTERRUPT_GRACE);
    }

    #[tokio::test(start_paused = true)]
    async fn interrupt_while_waiting_for_deliveries_gives_up_on_them() {
        let mut sink = StuckSink::default();
        let lines: Vec<_> = (0..3).map(|i| line(0, i, 0)).collect();
        let shutdown = tokio::time::sleep(Duration::from_secs(10));
        let summary = replay(
            input(&lines),
            &mut sink,
            &ReplayOptions::default(),
            shutdown,
        )
        .await
        .unwrap();

        assert!(sink.aborted);
        assert_eq!(summary.end, ReplayEnd::Interrupted);
        assert_eq!(summary.report.failed, 3);
    }

    /// An input that ends in an error leaves records to settle. Ctrl-C gives up
    /// on them, and the error still says what went wrong and what was lost.
    #[tokio::test(start_paused = true)]
    async fn interrupt_while_settling_after_an_error_gives_up_and_keeps_the_error() {
        let mut sink = StuckSink::default();
        let lines = [line(0, 0, 0), line(0, 1, 0), "{not json".to_owned()];
        let interrupt_at = Duration::from_secs(10);
        let started = Instant::now();
        let options = ReplayOptions::default();
        let shutdown = tokio::time::sleep(interrupt_at);
        // Bounded, so that an interrupt nobody listens for fails here instead
        // of waiting forever.
        let err = tokio::time::timeout(
            Duration::from_secs(60),
            replay(input(&lines), &mut sink, &options, shutdown),
        )
        .await
        .unwrap()
        .unwrap_err();

        // At once: the grace period is for a replay that was still sending.
        assert_eq!(started.elapsed(), interrupt_at);
        assert!(sink.aborted);
        let message = format!("{err:#}");
        assert!(
            message.contains("line 3 is not a capture record"),
            "{message}"
        );
        assert!(
            message.contains("replay stopped after 0 delivered and 2 failed"),
            "{message}"
        );
    }

    // -- --timestamps shift -----------------------------------------------------

    fn now_ms() -> i64 {
        crate::position::epoch_millis(std::time::SystemTime::now())
    }

    /// A capture line whose record has no timestamp at all.
    fn line_without_timestamp(offset: i64) -> String {
        Record {
            value: Some(format!("v{offset}").into_bytes()),
            ..Record::default()
        }
        .to_json_line()
    }

    /// Replays `lines` with `--timestamps shift` and returns the stamps that
    /// were sent, with the wall clock read just before and just after.
    async fn shifted(lines: &[String], pace: Pace) -> (Vec<Option<i64>>, i64, i64) {
        let mut sink = MemorySink::default();
        let options = ReplayOptions {
            pace,
            timestamps: Timestamps::Shift,
            ..ReplayOptions::default()
        };
        let before = now_ms();
        replay(input(lines), &mut sink, &options, pending())
            .await
            .unwrap();
        let after = now_ms();
        let stamps = sink
            .sent
            .iter()
            .map(|(_, record)| record.timestamp)
            .collect();
        (stamps, before, after)
    }

    fn assert_started_between(start: i64, before: i64, after: i64) {
        assert!(
            (before..=after).contains(&start),
            "the first stamp {start} is not the wall clock at the start, between {before} and {after}"
        );
    }

    /// 10_000 first, then 1 s, 5 s after it, and one record that is earlier
    /// than the first (the shape of `speed_keeps_the_original_spacing_scaled`).
    fn spaced_lines() -> [String; 4] {
        [
            line(0, 0, 10_000),
            line(0, 1, 11_000),
            line(1, 0, 9_000),
            line(0, 2, 15_000),
        ]
    }

    #[tokio::test]
    async fn shift_stamps_the_first_timestamped_record_with_the_start_time_and_keeps_every_distance(
    ) {
        let (stamps, before, after) = shifted(&spaced_lines(), Pace::Max).await;

        let start = stamps[0].unwrap();
        assert_started_between(start, before, after);
        assert_eq!(
            stamps,
            vec![
                Some(start),
                Some(start + 1_000),
                Some(start - 1_000),
                Some(start + 5_000)
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shift_stamps_do_not_depend_on_the_sending_speed() {
        for pace in [Pace::Max, Pace::Rate(4.0), Pace::Speed(10.0)] {
            let (stamps, before, after) = shifted(&spaced_lines(), pace).await;

            let start = stamps[0].unwrap();
            assert_started_between(start, before, after);
            assert_eq!(
                stamps,
                vec![
                    Some(start),
                    Some(start + 1_000),
                    Some(start - 1_000),
                    Some(start + 5_000)
                ],
                "{pace:?}"
            );
        }
    }

    #[tokio::test]
    async fn shift_leaves_records_without_a_timestamp_alone_and_never_anchors_on_them() {
        let lines = [
            line_without_timestamp(0),
            line(0, 1, 5_000),
            line_without_timestamp(2),
            line(0, 3, 6_000),
        ];
        let (stamps, before, after) = shifted(&lines, Pace::Max).await;

        let start = stamps[1].unwrap();
        assert_started_between(start, before, after);
        assert_eq!(stamps, vec![None, Some(start), None, Some(start + 1_000)]);
    }

    #[tokio::test]
    async fn shift_reads_a_recorded_zero_as_no_timestamp() {
        let lines = [
            line(0, 0, 0),
            line(0, 1, 5_000),
            line(0, 2, 0),
            line(0, 3, 6_000),
        ];
        let (stamps, before, after) = shifted(&lines, Pace::Max).await;

        let start = stamps[1].unwrap();
        assert_started_between(start, before, after);
        assert_eq!(stamps, vec![None, Some(start), None, Some(start + 1_000)]);
    }

    /// `--speed` and `--timestamps shift` read a recorded 0 the same way, so
    /// together they start the pacing and the stamps at the same record: the
    /// first one with a real timestamp.
    #[tokio::test(start_paused = true)]
    async fn speed_and_shift_start_at_the_first_real_timestamp_when_a_zero_comes_first() {
        const T: i64 = 1_700_000_000_000;
        let mut sink = MemorySink::default();
        let options = ReplayOptions {
            pace: Pace::Speed(10.0),
            timestamps: Timestamps::Shift,
            ..ReplayOptions::default()
        };
        let lines = [line(0, 0, 0), line(0, 1, T), line(0, 2, T + 10_000)];
        let before = now_ms();
        let finished = tokio::time::timeout(
            Duration::from_secs(5),
            replay(input(&lines), &mut sink, &options, pending()),
        )
        .await;
        assert!(
            finished.is_ok(),
            "a recorded 0 must not hold the next record back"
        );
        finished.unwrap().unwrap();
        let after = now_ms();

        let at: Vec<_> = sink.sent.iter().map(|(t, _)| t.as_millis()).collect();
        assert_eq!(at, vec![0, 0, 1_000]);
        let stamps: Vec<_> = sink.sent.iter().map(|(_, r)| r.timestamp).collect();
        let start = stamps[1].unwrap();
        assert_started_between(start, before, after);
        assert_eq!(stamps, vec![None, Some(start), Some(start + 10_000)]);
    }

    #[test]
    fn time_shift_adds_the_distance_from_the_first_usable_timestamp_to_the_origin() {
        let mut shift = TimeShift::new(1_000_000);

        assert_eq!(shift.stamp(None), None);
        assert_eq!(shift.stamp(Some(0)), None);
        assert_eq!(shift.stamp(Some(5_000)), Some(1_000_000));
        assert_eq!(shift.stamp(Some(7_500)), Some(1_002_500));
        assert_eq!(shift.stamp(Some(4_000)), Some(999_000));
        assert_eq!(shift.stamp(Some(0)), None);
        assert_eq!(shift.stamp(None), None);
    }

    #[test]
    fn time_shift_saturates_instead_of_overflowing() {
        // The distance from 1 to the largest value does not fit the sum.
        let mut shift = TimeShift::new(1_000);
        assert_eq!(shift.stamp(Some(1)), Some(1_000));
        assert_eq!(shift.stamp(Some(i64::MAX)), Some(i64::MAX));

        // The distance from the largest value to the smallest is clamped.
        let mut shift = TimeShift::new(1_000);
        assert_eq!(shift.stamp(Some(i64::MAX)), Some(1_000));
        assert_eq!(shift.stamp(Some(i64::MIN)), Some(i64::MIN + 1_000));

        // The distance from the smallest value to an ordinary one is clamped.
        let mut shift = TimeShift::new(1_000);
        assert_eq!(shift.stamp(Some(i64::MIN)), Some(1_000));
        assert_eq!(shift.stamp(Some(5)), Some(i64::MAX));
    }
}
