//! Fitness checks for the decisions in `docs/adr/`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;
use std::path::{Path, PathBuf};

fn rust_files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, found);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            found.push(path);
        }
    }
}

/// Whether the line names the `rdkafka` crate as an identifier: `rdkafka::x`,
/// `use rdkafka;`, `extern crate rdkafka`, `use rdkafka as k`. The word
/// "librdkafka" in a message does not count.
fn names_rdkafka(line: &str) -> bool {
    let word = |c: char| c.is_alphanumeric() || c == '_';
    line.match_indices("rdkafka").any(|(at, name)| {
        let before = line[..at].chars().next_back();
        let after = line[at + name.len()..].chars().next();
        !before.is_some_and(word) && !after.is_some_and(word)
    })
}

#[test]
fn the_rdkafka_check_sees_every_way_of_naming_the_crate() {
    for line in [
        "use rdkafka::consumer::Consumer;",
        "use rdkafka;",
        "extern crate rdkafka;",
        "use rdkafka as kafka;",
        "let c: rdkafka::ClientConfig = todo!();",
    ] {
        assert!(names_rdkafka(line), "{line}");
    }
    for line in [
        "tracing::debug!(target: \"librdkafka\", \"x\");",
        "let rdkafka_like = 1;",
        "let text = \"see librdkafka's CONFIGURATION.md\";",
    ] {
        assert!(!names_rdkafka(line), "{line}");
    }
}

/// ADR 0005: only `src/kafka/` may depend on the Kafka client.
#[test]
fn only_the_kafka_module_imports_rdkafka() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src, &mut files);
    assert!(files.len() > 5, "expected to scan the crate's sources");

    let offenders: Vec<_> = files
        .iter()
        .filter(|path| !path.starts_with(src.join("kafka")))
        .filter(|path| {
            fs::read_to_string(path)
                .unwrap()
                .lines()
                .any(|line| !line.trim_start().starts_with("//") && names_rdkafka(line))
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "rdkafka is used outside src/kafka/ (see docs/adr/0005): {offenders:?}"
    );
}
