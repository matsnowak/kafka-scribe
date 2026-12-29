//! Offline summary of a capture file.
//!
//! [`collect`] reads a JSON Lines capture and returns a [`Report`]: message
//! counts, per-partition offset ranges and gaps, key and value statistics,
//! and header usage. Nothing here touches Kafka.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::time::Duration;

use anyhow::Context;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde::Serialize;
use tokio::io::{AsyncBufRead, AsyncBufReadExt};

use crate::position::{format_duration, format_millis};
use crate::record::Record;

/// Reads a capture (JSON Lines) and summarizes it. Blank lines are skipped.
///
/// A line that does not decode is an error naming its 1-based line number
/// ("line 17 is not a capture record"). `top_keys` is the number of most
/// frequent keys to list in the report.
///
/// Memory grows with the number of distinct keys; see [`Stats`].
pub async fn collect<R>(input: R, top_keys: usize) -> anyhow::Result<Report>
where
    R: AsyncBufRead + Unpin,
{
    let mut lines = input.lines();
    let mut stats = Stats::new();
    let mut line_number = 0u64;
    while let Some(line) = lines.next_line().await.context("reading input")? {
        line_number += 1;
        if line.trim().is_empty() {
            continue;
        }
        let record = Record::from_json_line(&line)
            .with_context(|| format!("line {line_number} is not a capture record"))?;
        stats.add(&record);
    }
    Ok(stats.finish(top_keys))
}

/// Incremental builder of a [`Report`], used by [`collect`].
///
/// Exact distinct-key counting keeps every distinct key in memory together
/// with its count. That is fine for an MVP and for captures of a few million
/// messages; a capture with hundreds of millions of distinct keys will need
/// a sketch instead.
#[derive(Debug, Default)]
pub struct Stats {
    messages: u64,
    first_ts: Option<i64>,
    last_ts: Option<i64>,
    partitions: BTreeMap<(Option<String>, Option<i32>), PartitionAcc>,
    keys: HashMap<Vec<u8>, u64>,
    null_keys: u64,
    tombstones: u64,
    binary_values: u64,
    value_count: u64,
    bytes_total: u64,
    bytes_min: Option<u64>,
    bytes_max: Option<u64>,
    headers: HashMap<String, u64>,
}

#[derive(Debug, Default)]
struct PartitionAcc {
    messages: u64,
    offsets_seen: u64,
    first_offset: Option<i64>,
    last_offset: Option<i64>,
    previous_offset: Option<i64>,
    out_of_order: bool,
    first_ts: Option<i64>,
    last_ts: Option<i64>,
}

impl Stats {
    /// Creates an empty builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds one record to the summary.
    pub fn add(&mut self, record: &Record) {
        self.messages += 1;
        if let Some(ts) = record.timestamp {
            self.first_ts = Some(self.first_ts.map_or(ts, |t| t.min(ts)));
            self.last_ts = Some(self.last_ts.map_or(ts, |t| t.max(ts)));
        }

        let part = self
            .partitions
            .entry((record.topic.clone(), record.partition))
            .or_default();
        part.messages += 1;
        if let Some(offset) = record.offset {
            part.offsets_seen += 1;
            if part.previous_offset.is_some_and(|prev| offset <= prev) {
                part.out_of_order = true;
            }
            part.previous_offset = Some(offset);
            part.first_offset = Some(part.first_offset.map_or(offset, |o| o.min(offset)));
            part.last_offset = Some(part.last_offset.map_or(offset, |o| o.max(offset)));
        }
        if let Some(ts) = record.timestamp {
            part.first_ts = Some(part.first_ts.map_or(ts, |t| t.min(ts)));
            part.last_ts = Some(part.last_ts.map_or(ts, |t| t.max(ts)));
        }

        match &record.key {
            None => self.null_keys += 1,
            Some(key) => match self.keys.get_mut(key) {
                Some(count) => *count += 1,
                None => {
                    self.keys.insert(key.clone(), 1);
                }
            },
        }

        match &record.value {
            None => self.tombstones += 1,
            Some(value) => {
                let len = value.len() as u64;
                self.value_count += 1;
                self.bytes_total += len;
                self.bytes_min = Some(self.bytes_min.map_or(len, |m| m.min(len)));
                self.bytes_max = Some(self.bytes_max.map_or(len, |m| m.max(len)));
                if std::str::from_utf8(value).is_err() {
                    self.binary_values += 1;
                }
            }
        }

        let distinct: HashSet<&str> = record.headers.iter().map(|h| h.key.as_str()).collect();
        for key in distinct {
            match self.headers.get_mut(key) {
                Some(count) => *count += 1,
                None => {
                    self.headers.insert(key.to_owned(), 1);
                }
            }
        }
    }

    /// Finishes the summary, keeping the `top_keys` most frequent keys.
    pub fn finish(self, top_keys: usize) -> Report {
        let time_range = match (self.first_ts, self.last_ts) {
            (Some(first), Some(last)) => Some(TimeRange {
                first,
                last,
                first_rfc3339: format_millis(first),
                last_rfc3339: format_millis(last),
            }),
            _ => None,
        };

        let partitions = self
            .partitions
            .into_iter()
            .map(|((topic, partition), acc)| {
                let missing_offsets = match (acc.first_offset, acc.last_offset) {
                    (Some(first), Some(last)) => {
                        let span = i128::from(last) - i128::from(first) + 1;
                        let gaps = span - i128::from(acc.offsets_seen);
                        u64::try_from(gaps.max(0)).unwrap_or(u64::MAX)
                    }
                    _ => 0,
                };
                PartitionStats {
                    topic,
                    partition,
                    messages: acc.messages,
                    first_offset: acc.first_offset,
                    last_offset: acc.last_offset,
                    missing_offsets,
                    out_of_order: acc.out_of_order,
                    first_timestamp: acc.first_ts,
                    last_timestamp: acc.last_ts,
                }
            })
            .collect();

        let distinct = self.keys.len() as u64;
        let mut ranked: Vec<(Vec<u8>, u64)> = self.keys.into_iter().collect();
        ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let top = ranked
            .into_iter()
            .take(top_keys)
            .map(|(key, count)| TopKey {
                key: match String::from_utf8(key) {
                    Ok(text) => text,
                    Err(err) => format!("base64:{}", BASE64.encode(err.into_bytes())),
                },
                count,
            })
            .collect();

        let mut headers: Vec<HeaderStats> = self
            .headers
            .into_iter()
            .map(|(key, messages)| HeaderStats { key, messages })
            .collect();
        headers.sort_by(|a, b| b.messages.cmp(&a.messages).then_with(|| a.key.cmp(&b.key)));

        Report {
            messages: self.messages,
            time_range,
            partitions,
            keys: KeyStats {
                distinct,
                null: self.null_keys,
                top,
            },
            values: ValueStats {
                tombstones: self.tombstones,
                binary: self.binary_values,
                bytes_total: self.bytes_total,
                bytes_min: self.bytes_min,
                bytes_max: self.bytes_max,
                bytes_mean: (self.value_count > 0)
                    .then_some(self.bytes_total as f64 / self.value_count as f64),
            },
            headers,
        }
    }
}

/// A summary of a capture file.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Report {
    /// Total number of records.
    pub messages: u64,
    /// Earliest and latest timestamp, if any record has one.
    pub time_range: Option<TimeRange>,
    /// Per-partition figures, sorted by topic then partition. Records without
    /// a topic or partition group under `None`.
    pub partitions: Vec<PartitionStats>,
    /// Key statistics.
    pub keys: KeyStats,
    /// Value statistics.
    pub values: ValueStats,
    /// Header usage, most used first, ties by key.
    pub headers: Vec<HeaderStats>,
}

/// The span of message timestamps in a capture.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TimeRange {
    /// Smallest timestamp, in milliseconds since the Unix epoch.
    pub first: i64,
    /// Largest timestamp, in milliseconds since the Unix epoch.
    pub last: i64,
    /// `first` as an RFC 3339 UTC string.
    pub first_rfc3339: String,
    /// `last` as an RFC 3339 UTC string.
    pub last_rfc3339: String,
}

/// Figures for one topic partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PartitionStats {
    /// Topic, or `None` for records that carry none.
    pub topic: Option<String>,
    /// Partition, or `None` for records that carry none.
    pub partition: Option<i32>,
    /// Records in this partition.
    pub messages: u64,
    /// Smallest offset seen.
    pub first_offset: Option<i64>,
    /// Largest offset seen.
    pub last_offset: Option<i64>,
    /// Offsets inside `first_offset..=last_offset` with no record. Gaps are
    /// normal on compacted or transactional topics and in filtered captures.
    /// Duplicate offsets can hide gaps; see `out_of_order`.
    pub missing_offsets: u64,
    /// True when some record's offset was not greater than the one before it.
    pub out_of_order: bool,
    /// Smallest timestamp seen, in epoch milliseconds.
    pub first_timestamp: Option<i64>,
    /// Largest timestamp seen, in epoch milliseconds.
    pub last_timestamp: Option<i64>,
}

/// Key statistics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KeyStats {
    /// Number of distinct non-null keys.
    pub distinct: u64,
    /// Records with a null key.
    pub null: u64,
    /// The most frequent keys, most frequent first, ties by key bytes.
    pub top: Vec<TopKey>,
}

/// One frequent key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TopKey {
    /// The key as text, or `base64:<...>` when it is not valid UTF-8.
    pub key: String,
    /// Records carrying this key.
    pub count: u64,
}

/// Value statistics.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ValueStats {
    /// Records with a null value.
    pub tombstones: u64,
    /// Records whose value is not valid UTF-8.
    pub binary: u64,
    /// Total size of all non-null values, in bytes.
    pub bytes_total: u64,
    /// Smallest non-null value, in bytes.
    pub bytes_min: Option<u64>,
    /// Largest non-null value, in bytes.
    pub bytes_max: Option<u64>,
    /// Mean size of non-null values, in bytes.
    pub bytes_mean: Option<f64>,
}

/// How many records carry a header key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HeaderStats {
    /// Header key.
    pub key: String,
    /// Records carrying this key at least once.
    pub messages: u64,
}

impl Report {
    /// Human-readable multi-line text, ending with a newline.
    pub fn render_text(&self) -> String {
        const LABEL: usize = 12;
        let mut out = String::new();
        let label = |name: &str| format!("{name:<LABEL$}");

        let _ = writeln!(out, "{}{}", label("messages"), group(self.messages));
        if self.messages == 0 {
            return out;
        }

        if let Some(range) = &self.time_range {
            let secs = u64::try_from((range.last - range.first) / 1000).unwrap_or(0);
            let _ = writeln!(
                out,
                "{}{} .. {} ({})",
                label("time range"),
                range.first_rfc3339,
                range.last_rfc3339,
                format_duration(Duration::from_secs(secs)),
            );
        }

        let _ = writeln!(
            out,
            "{}{} distinct, {} null",
            label("keys"),
            group(self.keys.distinct),
            group(self.keys.null),
        );

        let v = &self.values;
        let mut sizes = format!("{} total", human_bytes(v.bytes_total as f64));
        if let (Some(min), Some(mean), Some(max)) = (v.bytes_min, v.bytes_mean, v.bytes_max) {
            let _ = write!(
                sizes,
                ", {} min, {} mean, {} max",
                human_bytes(min as f64),
                human_bytes(mean),
                human_bytes(max as f64),
            );
        }
        let _ = writeln!(
            out,
            "{}{}; {} tombstones, {} binary",
            label("values"),
            sizes,
            group(v.tombstones),
            group(v.binary),
        );

        if !self.partitions.is_empty() {
            out.push('\n');
            let mut rows: Vec<[String; 5]> = vec![[
                "topic".into(),
                "partition".into(),
                "messages".into(),
                "offsets".into(),
                "gaps".into(),
            ]];
            for p in &self.partitions {
                let offsets = match (p.first_offset, p.last_offset) {
                    (Some(first), Some(last)) => format!("{first}..{last}"),
                    _ => "-".into(),
                };
                let mut gaps = group(p.missing_offsets);
                if p.out_of_order {
                    gaps.push_str(" (out of order)");
                }
                rows.push([
                    p.topic.as_deref().map_or_else(|| "-".into(), printable),
                    p.partition.map_or_else(|| "-".into(), |n| n.to_string()),
                    group(p.messages),
                    offsets,
                    gaps,
                ]);
            }
            let mut widths = [0usize; 5];
            for row in &rows {
                for (width, cell) in widths.iter_mut().zip(row) {
                    *width = (*width).max(cell.chars().count());
                }
            }
            for row in &rows {
                let line = row
                    .iter()
                    .zip(widths)
                    .map(|(cell, width)| format!("{cell:<width$}"))
                    .collect::<Vec<_>>()
                    .join("  ");
                let _ = writeln!(out, "{}", line.trim_end());
            }
        }

        if !self.keys.top.is_empty() {
            out.push_str("\ntop keys\n");
            let rows: Vec<(String, String)> = self
                .keys
                .top
                .iter()
                .map(|k| (printable(&k.key), group(k.count)))
                .collect();
            push_counts(&mut out, &rows);
        }

        if !self.headers.is_empty() {
            out.push_str("\nheaders\n");
            let rows: Vec<(String, String)> = self
                .headers
                .iter()
                .map(|h| (printable(&h.key), group(h.messages)))
                .collect();
            push_counts(&mut out, &rows);
        }

        out
    }
}

/// Text from a capture, made safe to print: control characters are written
/// as escapes (`\u{1b}`), so a key or header name cannot drive the terminal
/// of whoever reads the summary. The JSON report needs no such step, because
/// JSON escapes them itself.
fn printable(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if ch.is_control() {
            out.extend(ch.escape_default());
        } else {
            out.push(ch);
        }
    }
    out
}

/// Appends indented `name  count` rows with right-aligned counts.
fn push_counts(out: &mut String, rows: &[(String, String)]) {
    let name_width = rows.iter().map(|r| r.0.chars().count()).max().unwrap_or(0);
    let count_width = rows.iter().map(|r| r.1.len()).max().unwrap_or(0);
    for (name, count) in rows {
        let _ = writeln!(out, "  {name:<name_width$}  {count:>count_width$}");
    }
}

/// Formats a count with comma thousands separators.
fn group(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, ch) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

/// Formats a byte size with binary units; whole bytes below 1 KiB, one
/// decimal above.
fn human_bytes(bytes: f64) -> String {
    const UNITS: [&str; 4] = ["B", "KiB", "MiB", "GiB"];
    if bytes < 1024.0 {
        return format!("{bytes:.0} B");
    }
    let mut value = bytes;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::record::Header;

    fn rec(topic: &str, partition: i32, offset: i64) -> Record {
        Record {
            topic: Some(topic.into()),
            partition: Some(partition),
            offset: Some(offset),
            timestamp: Some(1_796_824_800_000 + offset),
            key: Some(b"k".to_vec()),
            value: Some(b"v".to_vec()),
            headers: vec![],
        }
    }

    fn report(records: &[Record], top: usize) -> Report {
        let mut stats = Stats::new();
        for r in records {
            stats.add(r);
        }
        stats.finish(top)
    }

    fn keyed(key: Option<&[u8]>) -> Record {
        Record {
            key: key.map(<[u8]>::to_vec),
            ..Record::default()
        }
    }

    #[tokio::test]
    async fn empty_input() {
        let report = collect(&b""[..], 5).await.unwrap();
        assert_eq!(report.messages, 0);
        assert!(report.time_range.is_none());
        assert!(report.partitions.is_empty());
        assert_eq!(report.render_text(), "messages    0\n");
    }

    #[test]
    fn counts_offsets_and_gaps_per_partition() {
        let r = report(
            &[
                rec("orders", 1, 10),
                rec("orders", 0, 0),
                rec("orders", 0, 1),
                rec("orders", 0, 4),
                rec("orders", 1, 11),
            ],
            0,
        );
        assert_eq!(r.messages, 5);
        assert_eq!(r.partitions.len(), 2);
        let p0 = &r.partitions[0];
        assert_eq!((p0.partition, p0.messages), (Some(0), 3));
        assert_eq!((p0.first_offset, p0.last_offset), (Some(0), Some(4)));
        assert_eq!(p0.missing_offsets, 2);
        assert!(!p0.out_of_order);
        let p1 = &r.partitions[1];
        assert_eq!((p1.first_offset, p1.last_offset), (Some(10), Some(11)));
        assert_eq!(p1.missing_offsets, 0);
    }

    #[test]
    fn partitions_sort_by_topic_then_partition() {
        let r = report(&[rec("b", 0, 0), rec("a", 2, 0), rec("a", 1, 0)], 0);
        let order: Vec<_> = r
            .partitions
            .iter()
            .map(|p| (p.topic.clone().unwrap(), p.partition.unwrap()))
            .collect();
        assert_eq!(
            order,
            vec![("a".into(), 1), ("a".into(), 2), ("b".into(), 0)]
        );
    }

    #[test]
    fn out_of_order_and_duplicate_offsets_are_flagged() {
        let r = report(&[rec("t", 0, 5), rec("t", 0, 3), rec("t", 0, 6)], 0);
        let p = &r.partitions[0];
        assert!(p.out_of_order);
        assert_eq!((p.first_offset, p.last_offset), (Some(3), Some(6)));
        let r = report(&[rec("t", 0, 5), rec("t", 0, 5)], 0);
        assert!(r.partitions[0].out_of_order);
        assert_eq!(r.partitions[0].missing_offsets, 0);
    }

    #[test]
    fn records_without_coordinates_group_under_none() {
        let r = report(
            &[
                Record {
                    value: Some(b"a".to_vec()),
                    ..Record::default()
                },
                Record {
                    value: Some(b"b".to_vec()),
                    ..Record::default()
                },
            ],
            0,
        );
        assert_eq!(r.partitions.len(), 1);
        let p = &r.partitions[0];
        assert_eq!(
            (p.topic.as_deref(), p.partition, p.messages),
            (None, None, 2)
        );
        assert_eq!(
            (p.first_offset, p.last_offset, p.missing_offsets),
            (None, None, 0)
        );
        assert!(r.time_range.is_none());
        assert!(r
            .render_text()
            .contains("-      -          2         -        0"));
    }

    #[test]
    fn top_keys_order_ties_and_zero() {
        let mut records = vec![];
        for (key, n) in [("b", 2), ("a", 2), ("c", 5), ("d", 1)] {
            for _ in 0..n {
                records.push(keyed(Some(key.as_bytes())));
            }
        }
        let r = report(&records, 3);
        assert_eq!(r.keys.distinct, 4);
        let top: Vec<_> = r
            .keys
            .top
            .iter()
            .map(|k| (k.key.as_str(), k.count))
            .collect();
        assert_eq!(top, vec![("c", 5), ("a", 2), ("b", 2)]);
        assert!(report(&records, 0).keys.top.is_empty());
        assert_eq!(report(&records, 0).keys.distinct, 4);
    }

    #[test]
    fn null_keys_are_counted_apart_from_empty_keys() {
        let r = report(&[keyed(None), keyed(None), keyed(Some(b""))], 5);
        assert_eq!(r.keys.null, 2);
        assert_eq!(r.keys.distinct, 1);
        assert_eq!(r.keys.top[0].key, "");
    }

    #[test]
    fn binary_key_renders_as_base64() {
        let r = report(&[keyed(Some(&[0xff, 0x00, 0xfe]))], 5);
        assert_eq!(r.keys.top[0].key, "base64:/wD+");
    }

    #[test]
    fn tombstones_differ_from_empty_values() {
        let value = |v: Option<&[u8]>| Record {
            value: v.map(<[u8]>::to_vec),
            ..Record::default()
        };
        let r = report(
            &[
                value(None),
                value(Some(b"")),
                value(Some(b"abcd")),
                value(Some(&[0xff, 0xfe])),
            ],
            0,
        );
        let v = &r.values;
        assert_eq!((v.tombstones, v.binary), (1, 1));
        assert_eq!(v.bytes_total, 6);
        assert_eq!((v.bytes_min, v.bytes_max), (Some(0), Some(4)));
        assert_eq!(v.bytes_mean, Some(2.0));
    }

    #[test]
    fn values_without_any_non_null_have_no_size_stats() {
        let r = report(&[Record::default()], 0);
        assert_eq!(r.values.bytes_mean, None);
        assert_eq!(r.values.bytes_min, None);
        assert!(r.render_text().contains("0 B total; 1 tombstones"));
    }

    #[test]
    fn headers_count_records_not_occurrences() {
        let with = |headers: Vec<Header>| Record {
            headers,
            ..Record::default()
        };
        let r = report(
            &[
                with(vec![Header::text("b", "1"), Header::text("b", "2")]),
                with(vec![Header::text("a", "1"), Header::text("b", "3")]),
                with(vec![Header::text("c", "1")]),
            ],
            0,
        );
        let got: Vec<_> = r
            .headers
            .iter()
            .map(|h| (h.key.as_str(), h.messages))
            .collect();
        assert_eq!(got, vec![("b", 2), ("a", 1), ("c", 1)]);
    }

    #[test]
    fn time_range_spans_min_to_max() {
        let at = |ts: Option<i64>| Record {
            timestamp: ts,
            ..Record::default()
        };
        let r = report(
            &[
                at(Some(1_796_824_805_000)),
                at(None),
                at(Some(1_796_824_800_000)),
            ],
            0,
        );
        let range = r.time_range.unwrap();
        assert_eq!(
            (range.first, range.last),
            (1_796_824_800_000, 1_796_824_805_000)
        );
        assert_eq!(range.first_rfc3339, "2026-12-09T14:00:00.000Z");
        assert_eq!(range.last_rfc3339, "2026-12-09T14:00:05.000Z");
    }

    #[tokio::test]
    async fn collect_names_the_bad_line() {
        let input = format!("{}\n\nnot json\n", rec("t", 0, 0).to_json_line());
        let err = collect(input.as_bytes(), 5).await.unwrap_err();
        assert!(
            err.to_string().contains("line 3 is not a capture record"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn collect_skips_blank_lines() {
        let input = format!(
            "\n{}\n   \n{}\n",
            rec("t", 0, 0).to_json_line(),
            rec("t", 0, 1).to_json_line()
        );
        let r = collect(input.as_bytes(), 5).await.unwrap();
        assert_eq!(r.messages, 2);
    }

    #[test]
    fn text_report_escapes_control_characters_from_the_capture() {
        // A key, a header name and a topic that would retitle the terminal.
        let hostile = "\u{1b}]0;owned\u{7}";
        let mut record = rec(hostile, 0, 0);
        record.key = Some(hostile.as_bytes().to_vec());
        record.headers = vec![Header::text(hostile, "v")];
        let r = report(&[record], 5);

        let text = r.render_text();
        assert!(
            !text.chars().any(|c| c.is_control() && c != '\n'),
            "{text:?}"
        );
        assert_eq!(text.matches("\\u{1b}]0;owned\\u{7}").count(), 3, "{text}");
        // The JSON report keeps the exact text; JSON escapes it on its own.
        assert_eq!(r.keys.top[0].key, hostile);
    }

    #[test]
    fn render_text_snapshot() {
        let mk =
            |partition: i32, offset: i64, ts: i64, key: Option<&str>, value: Option<&str>| Record {
                topic: Some("orders".into()),
                partition: Some(partition),
                offset: Some(offset),
                timestamp: Some(ts),
                key: key.map(|k| k.as_bytes().to_vec()),
                value: value.map(|v| v.as_bytes().to_vec()),
                headers: vec![Header::text("trace-id", "x")],
            };
        let base = 1_796_824_800_000;
        let big = "x".repeat(2000);
        let r = report(
            &[
                mk(0, 1000, base, Some("user-17"), Some("0123456789")),
                mk(
                    0,
                    1001,
                    base + 1_000,
                    Some("user-17"),
                    Some("01234567890123456789"),
                ),
                mk(0, 1004, base + 62_000, Some("user-3"), None),
                mk(1, 7, base + 90_500, None, Some(&big)),
                mk(1, 6, base + 91_000, Some("user-3"), Some("")),
            ],
            2,
        );
        let expected = "\
messages    5
time range  2026-12-09T14:00:00.000Z .. 2026-12-09T14:01:31.000Z (1m 31s)
keys        2 distinct, 1 null
values      2.0 KiB total, 0 B min, 508 B mean, 2.0 KiB max; 1 tombstones, 0 binary

topic   partition  messages  offsets     gaps
orders  0          3         1000..1004  2
orders  1          2         6..7        0 (out of order)

top keys
  user-17  2
  user-3   2

headers
  trace-id  5
";
        assert_eq!(r.render_text(), expected);
    }

    #[test]
    fn json_has_the_documented_top_level_keys() {
        let r = report(&[rec("t", 0, 0)], 1);
        let json = serde_json::to_value(&r).unwrap();
        let keys: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
        for expected in [
            "messages",
            "time_range",
            "partitions",
            "keys",
            "values",
            "headers",
        ] {
            assert!(keys.iter().any(|k| k == expected), "missing {expected}");
        }
        assert!(json["time_range"]["first_rfc3339"].is_string());
        assert!(serde_json::to_string_pretty(&r).is_ok());
    }

    #[test]
    fn number_formatting() {
        assert_eq!(group(0), "0");
        assert_eq!(group(999), "999");
        assert_eq!(group(1_204), "1,204");
        assert_eq!(group(1_234_567), "1,234,567");
        assert_eq!(human_bytes(96.0), "96 B");
        assert_eq!(human_bytes(1229.0), "1.2 KiB");
        assert_eq!(human_bytes(1.5 * 1024.0 * 1024.0), "1.5 MiB");
        assert_eq!(human_bytes(3.0 * 1024.0 * 1024.0 * 1024.0), "3.0 GiB");
    }
}
