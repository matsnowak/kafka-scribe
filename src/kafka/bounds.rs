//! Stop bookkeeping of a bounded capture.
//!
//! Pure on purpose: it knows partitions and offsets only, so it can be tested
//! without a broker. [`super::source::KafkaSource`] feeds it what the consumer
//! reports and does the librdkafka side effects.

use std::collections::BTreeMap;

/// What to do with a record, and whether its partition is now finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Not part of the capture: the partition is finished or the offset is
    /// at or past the stop.
    Drop {
        /// The record itself ended the partition.
        finishes: bool,
    },
    /// Part of the capture.
    Keep {
        /// The record is the last one the partition needs.
        finishes: bool,
    },
}

/// A partition that ended before the offset the capture planned to stop at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shortfall {
    /// Partition number.
    pub partition: i32,
    /// The offset the consumer was at when the partition ended.
    pub reached: i64,
    /// The offset the capture planned to stop before.
    pub planned: i64,
}

impl Shortfall {
    /// How many offsets were not read.
    pub fn missing(&self) -> i64 {
        self.planned - self.reached
    }
}

/// Partitions still being read, with the offset to stop before.
#[derive(Debug, Clone, Default)]
pub struct Bounds {
    stops: BTreeMap<i32, i64>,
}

impl Bounds {
    /// Starts from the partitions that still have something to read.
    pub fn new(stops: BTreeMap<i32, i64>) -> Self {
        Self { stops }
    }

    /// True when every partition is finished.
    pub fn is_done(&self) -> bool {
        self.stops.is_empty()
    }

    /// Judges a record. A finished or unknown partition drops it.
    pub fn on_record(&mut self, partition: i32, offset: i64) -> Verdict {
        let Some(&stop) = self.stops.get(&partition) else {
            return Verdict::Drop { finishes: false };
        };
        if offset >= stop {
            self.stops.remove(&partition);
            return Verdict::Drop { finishes: true };
        }
        let finishes = offset + 1 >= stop;
        if finishes {
            self.stops.remove(&partition);
        }
        Verdict::Keep { finishes }
    }

    /// The partition reported its end with the consumer at `position`, the
    /// next offset it would read. Finishes the partition and reports a
    /// shortfall when that is before the planned stop.
    pub fn on_end(&mut self, partition: i32, position: i64) -> Option<Shortfall> {
        let planned = self.stops.remove(&partition)?;
        (position < planned).then_some(Shortfall {
            partition,
            reached: position,
            planned,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn bounds(stops: &[(i32, i64)]) -> Bounds {
        Bounds::new(stops.iter().copied().collect())
    }

    #[test]
    fn a_record_before_the_stop_is_kept() {
        let mut b = bounds(&[(0, 10)]);
        assert_eq!(b.on_record(0, 3), Verdict::Keep { finishes: false });
        assert!(!b.is_done());
    }

    #[test]
    fn the_record_before_the_stop_is_kept_and_finishes_the_partition() {
        let mut b = bounds(&[(0, 10)]);
        assert_eq!(b.on_record(0, 9), Verdict::Keep { finishes: true });
        assert!(b.is_done());
    }

    #[test]
    fn a_record_at_or_past_the_stop_is_dropped_and_finishes_the_partition() {
        let mut at = bounds(&[(0, 10)]);
        assert_eq!(at.on_record(0, 10), Verdict::Drop { finishes: true });
        assert!(at.is_done());
        let mut past = bounds(&[(0, 10)]);
        assert_eq!(past.on_record(0, 25), Verdict::Drop { finishes: true });
        assert!(past.is_done());
    }

    #[test]
    fn a_record_for_a_finished_or_unknown_partition_is_dropped() {
        let mut b = bounds(&[(0, 10), (1, 5)]);
        b.on_record(0, 9);
        assert_eq!(b.on_record(0, 9), Verdict::Drop { finishes: false });
        assert_eq!(b.on_record(7, 0), Verdict::Drop { finishes: false });
        assert!(!b.is_done());
    }

    #[test]
    fn an_end_at_the_stop_reports_nothing() {
        let mut b = bounds(&[(0, 10)]);
        assert_eq!(b.on_end(0, 10), None);
        assert!(b.is_done());
    }

    #[test]
    fn an_end_below_the_stop_reports_the_shortfall() {
        let mut b = bounds(&[(2, 1620)]);
        let shortfall = b.on_end(2, 1500).unwrap();
        assert_eq!(
            shortfall,
            Shortfall {
                partition: 2,
                reached: 1500,
                planned: 1620
            }
        );
        assert_eq!(shortfall.missing(), 120);
        assert!(b.is_done());
    }

    #[test]
    fn an_end_for_an_unknown_partition_reports_nothing() {
        let mut b = bounds(&[(0, 10)]);
        assert_eq!(b.on_end(3, 0), None);
        assert!(!b.is_done());
    }

    #[test]
    fn it_is_done_only_when_every_partition_finished() {
        let mut b = bounds(&[(0, 10), (1, 5)]);
        b.on_record(0, 9);
        assert!(!b.is_done());
        b.on_end(1, 5);
        assert!(b.is_done());
    }

    #[test]
    fn no_partitions_is_done_at_once() {
        assert!(bounds(&[]).is_done());
    }
}
