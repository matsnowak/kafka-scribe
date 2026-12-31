//! Command-line tests that need no broker: the real `kscribe` binary, its exit
//! statuses and its messages, as the README documents them.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::process::{Command, Output};

use tempfile::TempDir;

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_kscribe"));
    command
        .args(args)
        .env_remove("KSCRIBE_BROKERS")
        .env_remove("KSCRIBE_CONFIG_FILE");
    command
}

fn run(args: &[&str]) -> Output {
    command(args).output().unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn write_capture(dir: &Path, name: &str, lines: &[String]) -> String {
    let file = dir.join(name);
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
    file.to_str().unwrap().to_owned()
}

fn numbered_lines(n: usize) -> Vec<String> {
    (0..n)
        .map(|i| {
            format!(
                r#"{{"topic":"t","partition":0,"offset":{i},"timestamp":1700000000000,"key":"k{i}","value":"v{i}","headers":[]}}"#
            )
        })
        .collect()
}

#[cfg(unix)]
#[test]
fn interrupting_a_paced_dry_run_exits_130() {
    use std::io::Write;
    use std::process::Stdio;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    let mut child = command(&["replay", "-", "--dry-run", "--topic", "t", "--rate", "1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id().to_string();

    // kscribe reads its input only once it handles signals. A blank line, which
    // it skips, longer than any pipe buffer is written in full only after that,
    // however slowly the process starts.
    let mut input = child.stdin.take().unwrap();
    let mut blank = vec![b' '; 2 << 20];
    blank.push(b'\n');
    input.write_all(&blank).unwrap();
    // At one record per second these would take over a minute and a half.
    let records = numbered_lines(100).join("\n") + "\n";
    input.write_all(records.as_bytes()).unwrap();
    Command::new("kill").args(["-INT", &pid]).status().unwrap();

    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(child.wait_with_output());
    });
    let output = rx
        .recv_timeout(Duration::from_secs(30))
        .unwrap_or_else(|_| {
            let _ = Command::new("kill").args(["-KILL", &pid]).status();
            panic!("kscribe ignored SIGINT");
        })
        .unwrap();

    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(130), "{stderr}");
    assert!(stderr.contains("dry run interrupted"), "{stderr}");
    assert!(output.stdout.is_empty());
}

#[test]
fn a_completed_dry_run_exits_0_and_writes_nothing_to_standard_output() {
    let dir = TempDir::new().unwrap();
    let file = write_capture(dir.path(), "c.jsonl", &numbered_lines(3));
    let output = run(&["replay", &file, "--dry-run", "--topic", "t"]);

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(output.stdout.is_empty(), "{}", text(&output.stdout));
    assert!(text(&output.stderr).contains("3 messages would be sent"));
}

#[test]
fn replay_accepts_timestamps_shift() {
    let dir = TempDir::new().unwrap();
    let file = write_capture(dir.path(), "c.jsonl", &numbered_lines(3));
    let output = run(&[
        "replay",
        &file,
        "--dry-run",
        "--topic",
        "t",
        "--timestamps",
        "shift",
    ]);

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(output.stdout.is_empty(), "{}", text(&output.stdout));
    assert!(text(&output.stderr).contains("3 messages would be sent"));
}

#[test]
fn replay_help_says_shift_keeps_the_spacing_whatever_the_sending_speed() {
    // Colour would put escape codes inside the possible-value names.
    let output = command(&["replay", "--help"])
        .env_remove("CLICOLOR_FORCE")
        .env("NO_COLOR", "1")
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    // The help wraps lines, so compare words rather than lines.
    let help = text(&output.stdout)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let shift_entry = help.split("shift:").nth(1).unwrap_or_default();
    assert!(
        shift_entry.contains("whatever the sending speed"),
        "the entry for shift does not say it: {help}"
    );
}

#[test]
fn an_unknown_timestamps_mode_exits_2_and_lists_shift_among_the_possible_values() {
    let dir = TempDir::new().unwrap();
    let file = write_capture(dir.path(), "c.jsonl", &numbered_lines(1));
    let output = run(&[
        "replay",
        &file,
        "--dry-run",
        "--topic",
        "t",
        "--timestamps",
        "bogus",
    ]);

    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(output.stdout.is_empty(), "{}", text(&output.stdout));
    assert!(stderr.contains("bogus"), "{stderr}");
    assert!(stderr.contains("shift"), "{stderr}");
}

#[test]
fn an_unknown_flag_exits_2() {
    let output = run(&["stats", "--no-such-flag"]);
    assert_eq!(output.status.code(), Some(2), "{}", text(&output.stderr));
    assert!(output.stdout.is_empty());
}

#[test]
fn stats_on_a_missing_file_exits_1_and_names_the_file() {
    let dir = TempDir::new().unwrap();
    let missing = dir.path().join("missing.jsonl");
    let output = run(&["stats", missing.to_str().unwrap()]);

    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("missing.jsonl"), "{stderr}");
}

#[test]
fn replay_names_the_line_that_is_not_json() {
    let dir = TempDir::new().unwrap();
    let mut lines = numbered_lines(3);
    lines[1] = "{this is not json".to_owned();
    let file = write_capture(dir.path(), "bad.jsonl", &lines);
    let output = run(&["replay", &file, "--dry-run", "--topic", "t"]);

    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("line 2"), "{stderr}");
}

#[test]
fn completions_for_bash_print_a_script_that_mentions_kscribe() {
    let output = run(&["completions", "bash"]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(text(&output.stdout).contains("kscribe"));
}
