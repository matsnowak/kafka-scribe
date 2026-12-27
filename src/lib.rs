//! Engine behind the `kscribe` command-line tool.
//!
//! kafka-scribe records Kafka messages to JSON Lines files and replays them
//! with their keys, values, headers, partitions and timestamps intact.
//!
//! The command-line interface and the [capture file format](record) are the
//! supported surface of this project. This library exists so the binary and
//! its tests can share code; its API may change between releases.
//!
//! - [`record`]: the capture record and its lossless JSON Lines encoding.
//! - [`capture`] and [`replay`]: the two pipelines, free of Kafka types.
//! - [`stats`]: offline summary of a capture file.
//! - [`human`]: numbers formatted for people.
//! - [`kafka`]: the librdkafka adapters behind the pipelines.

pub mod capture;
pub mod filter;
pub mod human;
pub mod kafka;
pub mod position;
pub mod record;
pub mod replay;
pub mod stats;
