# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `kscribe capture`: record Kafka messages to JSON Lines files.
- `kscribe replay`: send captured messages to any topic or cluster, preserving
  key, value, headers, partition and timestamp.
- `kscribe stats`: summarize a capture offline.
- `kscribe completions <shell>`: generate shell completions.
- Lossless JSONL capture format v1.
- Prebuilt binaries for Linux (static musl: x86_64-unknown-linux-musl, aarch64-unknown-linux-musl) and macOS (aarch64-apple-darwin).

### Removed

- Pre-rewrite prototype code: directory-per-message storage, the `store`
  command name and unimplemented flags.
