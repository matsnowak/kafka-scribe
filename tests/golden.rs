//! Golden-file tests that pin the capture format.
//!
//! `tests/fixtures/capture-v1.jsonl` is a hand-written capture in the exact
//! form `kscribe capture` writes. It is never rewritten by a test. The two
//! expected stats reports next to it are compared byte for byte.
//!
//! After an intended change to the stats output, rewrite the two reports with
//!
//! ```text
//! KSCRIBE_BLESS=1 cargo test --test golden
//! ```
//!
//! and review the diff by hand before committing it. A golden file blesses
//! whatever it holds.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use kafka_scribe::record::Record;

const FIXTURE: &str = "tests/fixtures/capture-v1.jsonl";
const STATS_TEXT: &str = "tests/fixtures/capture-v1.stats.txt";
const STATS_JSON: &str = "tests/fixtures/capture-v1.stats.json";

fn path(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(relative)
}

fn fixture_lines() -> Vec<String> {
    std::fs::read_to_string(path(FIXTURE))
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn fixture_records() -> Vec<Record> {
    fixture_lines()
        .iter()
        .map(|line| Record::from_json_line(line).unwrap())
        .collect()
}

fn kscribe(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_kscribe"))
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .env_remove("KSCRIBE_BROKERS")
        .env_remove("KSCRIBE_CONFIG_FILE")
        .output()
        .unwrap()
}

fn blessing() -> bool {
    std::env::var("KSCRIBE_BLESS").is_ok_and(|v| v == "1")
}

/// Compares `actual` with the golden file, or rewrites the file when blessing.
fn check_golden(golden: &str, actual: &[u8]) {
    let file = path(golden);
    if blessing() {
        std::fs::write(&file, actual).unwrap();
        return;
    }
    let expected = std::fs::read(&file).unwrap();
    assert_eq!(
        String::from_utf8_lossy(&expected),
        String::from_utf8_lossy(actual),
        "{golden} differs; rerun with KSCRIBE_BLESS=1 if the change is intended"
    );
}

#[test]
fn every_fixture_line_survives_decode_and_encode_byte_for_byte() {
    let lines = fixture_lines();
    assert!(lines.len() >= 12, "the fixture lost lines");
    for (index, line) in lines.iter().enumerate() {
        let record = Record::from_json_line(line)
            .unwrap_or_else(|e| panic!("line {} does not decode: {e}", index + 1));
        assert_eq!(
            &record.to_json_line(),
            line,
            "line {} changed on the way through the codec",
            index + 1
        );
    }
}

#[test]
fn decoded_fixture_keeps_bytes_nulls_and_header_order() {
    let records = fixture_records();

    // Line 3: a base64 key.
    assert_eq!(
        records[2].key.as_deref(),
        Some(&[0xde, 0xad, 0xbe, 0xef][..])
    );
    // Line 4: a base64 value.
    assert_eq!(
        records[3].value.as_deref(),
        Some(&[0xff, 0xfe, 0x00, 0x01][..])
    );
    // Line 5: a null key.
    assert_eq!(records[4].key, None);
    // Line 6: a tombstone.
    assert_eq!(records[5].value, None);
    // Line 7: an empty key and an empty value are not null.
    assert_eq!(records[6].key, Some(vec![]));
    assert_eq!(records[6].value, Some(vec![]));

    // Line 8: header order, a repeated key, a null value and a base64 value.
    let headers: Vec<_> = records[7]
        .headers
        .iter()
        .map(|h| (h.key.as_str(), h.value.as_deref()))
        .collect();
    assert_eq!(
        headers,
        vec![
            ("tag", Some(&b"a"[..])),
            ("empty", None),
            ("blob", Some(&[0x80, 0x81, 0x82][..])),
            ("tag", Some(&b"b"[..])),
        ]
    );

    // Line 9: escapes decode to the original characters.
    assert_eq!(
        records[8].value.as_deref(),
        Some(&b"line one\nline two\ttabbed \"quoted\" back\\slash \x01 control"[..])
    );
    // Line 10: non-ASCII text.
    assert_eq!(
        records[9].value.as_deref(),
        Some("Zażółć gęślą jaźń 🚀".as_bytes())
    );
    // Line 11: no timestamp.
    assert_eq!(records[10].timestamp, None);
}

#[test]
fn stats_text_report_matches_the_golden_file() {
    let output = kscribe(&["stats", FIXTURE]);
    assert!(output.status.success(), "{output:?}");
    check_golden(STATS_TEXT, &output.stdout);
}

#[test]
fn stats_json_report_matches_the_golden_file() {
    let output = kscribe(&["stats", FIXTURE, "--json"]);
    assert!(output.status.success(), "{output:?}");
    check_golden(STATS_JSON, &output.stdout);
}

#[test]
fn dry_run_replay_of_the_fixture_reports_every_record() {
    let count = fixture_lines().len();
    let output = kscribe(&["replay", FIXTURE, "--dry-run", "--topic", "anything"]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!("{count} messages would be sent")),
        "{stderr}"
    );
}
