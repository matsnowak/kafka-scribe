//! Capture: drain a source of records into a JSON Lines writer.
//!
//! This module knows nothing about Kafka. It pulls records from a
//! [`RecordSource`], applies the filter and the count limit, and writes one
//! line per record. The Kafka side lives in [`crate::kafka::source`].

use std::collections::BTreeSet;
use std::future::Future;
use std::io;
use std::time::{Duration, Instant};

use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::filter::Filter;
use crate::record::Record;

/// A stream of records that ends on its own or runs until interrupted.
pub trait RecordSource {
    /// Returns the next record, or `None` once the source is exhausted.
    ///
    /// Must be cancel safe: dropping the returned future must not lose a
    /// record.
    fn next(&mut self) -> impl Future<Output = anyhow::Result<Option<Record>>>;
}

/// What to keep from the source.
#[derive(Debug, Default, Clone)]
pub struct CaptureOptions {
    /// Only records passing this filter are written.
    pub filter: Filter,
    /// Stop after writing this many records.
    pub count: Option<u64>,
}

/// Why a capture ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureEnd {
    /// The source had no more records.
    SourceExhausted,
    /// The `count` limit was reached.
    CountReached,
    /// The shutdown signal fired.
    Interrupted,
    /// The reader of our output went away (for example `kscribe capture | head`).
    OutputClosed,
}

/// The outcome of a capture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureSummary {
    /// Records read from the source.
    pub scanned: u64,
    /// Records that passed the filter and were written.
    pub written: u64,
    /// Bytes written, newlines included.
    pub bytes: u64,
    /// Partitions that contributed at least one written record.
    pub partitions: BTreeSet<i32>,
    /// Why the capture ended.
    pub end: CaptureEnd,
    /// Wall-clock duration.
    pub elapsed: Duration,
}

/// How often buffered output is pushed to the writer while records trickle in.
const FLUSH_INTERVAL: Duration = Duration::from_millis(500);

/// Copies records from `source` to `out` until the source ends, the count
/// limit is hit, `shutdown` resolves, or the output is closed.
///
/// Output is flushed before returning, whatever the reason for stopping,
/// including a source error.
pub async fn capture<S, W>(
    source: &mut S,
    out: &mut W,
    options: &CaptureOptions,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<CaptureSummary>
where
    S: RecordSource,
    W: AsyncWrite + Unpin,
{
    let started = Instant::now();
    let mut summary = CaptureSummary {
        scanned: 0,
        written: 0,
        bytes: 0,
        partitions: BTreeSet::new(),
        end: CaptureEnd::SourceExhausted,
        elapsed: Duration::ZERO,
    };
    let mut flush_tick = tokio::time::interval(FLUSH_INTERVAL);
    flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut dirty = false;
    tokio::pin!(shutdown);

    let outcome: anyhow::Result<CaptureEnd> = async {
        loop {
            if options.count.is_some_and(|limit| summary.written >= limit) {
                return Ok(CaptureEnd::CountReached);
            }
            let record = tokio::select! {
                biased;
                () = &mut shutdown => return Ok(CaptureEnd::Interrupted),
                next = source.next() => match next? {
                    Some(record) => record,
                    None => return Ok(CaptureEnd::SourceExhausted),
                },
                _ = flush_tick.tick(), if dirty => {
                    match out.flush().await {
                        Ok(()) => dirty = false,
                        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => {
                            return Ok(CaptureEnd::OutputClosed);
                        }
                        Err(e) => return Err(e.into()),
                    }
                    continue;
                }
            };

            summary.scanned += 1;
            if !options.filter.matches(&record) {
                continue;
            }
            let mut line = record.to_json_line();
            line.push('\n');
            match out.write_all(line.as_bytes()).await {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::BrokenPipe => {
                    return Ok(CaptureEnd::OutputClosed);
                }
                Err(e) => return Err(e.into()),
            }
            dirty = true;
            summary.written += 1;
            summary.bytes += line.len() as u64;
            if let Some(partition) = record.partition {
                summary.partitions.insert(partition);
            }
        }
    }
    .await;

    // Push out what was written even when the capture failed: the records
    // read before a source error are still good.
    let flushed = out.flush().await;
    summary.end = outcome?;
    match flushed {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => summary.end = CaptureEnd::OutputClosed,
        Err(e) => return Err(e.into()),
    }
    summary.elapsed = started.elapsed();
    Ok(summary)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::future::pending;

    struct VecSource(VecDeque<Record>);

    impl RecordSource for VecSource {
        async fn next(&mut self) -> anyhow::Result<Option<Record>> {
            Ok(self.0.pop_front())
        }
    }

    /// Yields its records, then waits forever, like a followed topic.
    struct EndlessSource(VecDeque<Record>);

    impl RecordSource for EndlessSource {
        async fn next(&mut self) -> anyhow::Result<Option<Record>> {
            match self.0.pop_front() {
                Some(record) => Ok(Some(record)),
                None => pending().await,
            }
        }
    }

    fn records(n: usize) -> VecDeque<Record> {
        (0..n)
            .map(|i| Record {
                topic: Some("t".into()),
                partition: Some((i % 2) as i32),
                offset: Some(i as i64),
                timestamp: Some(1_000 + i as i64),
                key: Some(format!("k{i}").into_bytes()),
                value: Some(format!("v{i}").into_bytes()),
                headers: vec![],
            })
            .collect()
    }

    fn decode(out: &[u8]) -> Vec<Record> {
        std::str::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| Record::from_json_line(l).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn writes_every_record_as_one_line() {
        let mut source = VecSource(records(5));
        let mut out = Vec::new();
        let summary = capture(&mut source, &mut out, &CaptureOptions::default(), pending())
            .await
            .unwrap();

        assert_eq!(summary.end, CaptureEnd::SourceExhausted);
        assert_eq!((summary.scanned, summary.written), (5, 5));
        assert_eq!(summary.bytes, out.len() as u64);
        assert_eq!(summary.partitions, BTreeSet::from([0, 1]));
        assert_eq!(decode(&out), Vec::from(records(5)));
    }

    #[tokio::test]
    async fn count_limits_written_records_not_scanned_ones() {
        let mut source = VecSource(records(10));
        let mut out = Vec::new();
        let options = CaptureOptions {
            filter: Filter {
                key: Some(regex::bytes::Regex::new("^k[13579]$").unwrap()),
                ..Filter::default()
            },
            count: Some(2),
        };
        let summary = capture(&mut source, &mut out, &options, pending())
            .await
            .unwrap();

        assert_eq!(summary.end, CaptureEnd::CountReached);
        assert_eq!(summary.written, 2);
        assert_eq!(summary.scanned, 4); // k0, k1, k2, k3
        let keys: Vec<_> = decode(&out).into_iter().map(|r| r.key.unwrap()).collect();
        assert_eq!(keys, vec![b"k1".to_vec(), b"k3".to_vec()]);
    }

    #[tokio::test]
    async fn shutdown_stops_an_endless_source_and_keeps_what_was_read() {
        let mut source = EndlessSource(records(3));
        let mut out = Vec::new();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let shutdown = async {
            let _ = stopped.await;
        };
        let options = CaptureOptions::default();
        let summary = {
            let run = capture(&mut source, &mut out, &options, shutdown);
            tokio::pin!(run);

            // Let the capture drain the three records, then interrupt it.
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut run)
                    .await
                    .is_err(),
                "an endless source must not finish on its own"
            );
            stop.send(()).unwrap();
            run.await.unwrap()
        };

        assert_eq!(summary.end, CaptureEnd::Interrupted);
        assert_eq!(summary.written, 3);
        assert_eq!(decode(&out).len(), 3);
    }

    #[tokio::test]
    async fn closed_output_ends_the_capture_cleanly() {
        struct ClosedPipe;
        impl AsyncWrite for ClosedPipe {
            fn poll_write(
                self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                _: &[u8],
            ) -> std::task::Poll<io::Result<usize>> {
                std::task::Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
            }
            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }

        let mut source = VecSource(records(3));
        let summary = capture(
            &mut source,
            &mut ClosedPipe,
            &CaptureOptions::default(),
            pending(),
        )
        .await
        .unwrap();
        assert_eq!(summary.end, CaptureEnd::OutputClosed);
        assert_eq!(summary.written, 0);
    }

    /// Accepts every write, but its flush finds the reader gone.
    struct FlushFails;

    impl AsyncWrite for FlushFails {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn a_pipe_that_closes_during_the_final_flush_ends_the_capture_cleanly() {
        let mut source = VecSource(records(3));
        let summary = capture(
            &mut source,
            &mut FlushFails,
            &CaptureOptions::default(),
            pending(),
        )
        .await
        .unwrap();
        assert_eq!(summary.end, CaptureEnd::OutputClosed);
        assert_eq!(summary.written, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_pipe_that_closes_during_the_periodic_flush_ends_a_followed_capture() {
        // The source never ends, so only the timed flush can notice the pipe.
        let mut source = EndlessSource(records(2));
        let summary = capture(
            &mut source,
            &mut FlushFails,
            &CaptureOptions::default(),
            pending(),
        )
        .await
        .unwrap();
        assert_eq!(summary.end, CaptureEnd::OutputClosed);
        assert_eq!(summary.written, 2);
    }

    #[tokio::test]
    async fn records_read_before_a_source_error_reach_the_output() {
        struct FailsAfter(VecDeque<Record>);
        impl RecordSource for FailsAfter {
            async fn next(&mut self) -> anyhow::Result<Option<Record>> {
                match self.0.pop_front() {
                    Some(record) => Ok(Some(record)),
                    None => anyhow::bail!("topic was deleted"),
                }
            }
        }

        // A buffered writer, as the command line uses: nothing reaches the
        // inner buffer until a flush.
        let mut out = tokio::io::BufWriter::new(Vec::new());
        let err = capture(
            &mut FailsAfter(records(3)),
            &mut out,
            &CaptureOptions::default(),
            pending(),
        )
        .await
        .unwrap_err();

        assert!(err.to_string().contains("topic was deleted"));
        assert_eq!(decode(out.get_ref()).len(), 3);
    }

    #[tokio::test]
    async fn source_errors_propagate() {
        struct Failing;
        impl RecordSource for Failing {
            async fn next(&mut self) -> anyhow::Result<Option<Record>> {
                anyhow::bail!("broker went away")
            }
        }
        let mut out = Vec::new();
        let err = capture(
            &mut Failing,
            &mut out,
            &CaptureOptions::default(),
            pending(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("broker went away"));
    }
}
