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
                .any(|line| !line.trim_start().starts_with("//") && line.contains("rdkafka::"))
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "rdkafka is used outside src/kafka/ (see docs/adr/0005): {offenders:?}"
    );
}
