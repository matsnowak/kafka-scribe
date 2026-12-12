# Contributing

Bug reports, feature requests and pull requests are welcome. For anything
larger than a small fix, open an issue first so we can agree on the approach.

## Prerequisites

- Rust (stable, edition 2021) via [rustup](https://rustup.rs)
- `cmake`, a C/C++ toolchain, `perl` and `make` (needed to build `rdkafka`)
- [`just`](https://github.com/casey/just)
- Docker with `docker compose`, only for the end-to-end tests

Windows is not supported at the moment.

## Development workflow

| Command          | What it does                                                    |
| ---------------- | --------------------------------------------------------------- |
| `just check`     | `cargo fmt`, `cargo clippy` and the unit tests                  |
| `just kafka-up`  | Starts a single-node Kafka via `docker compose` (`localhost:19092`) |
| `just kafka-down`| Stops and removes it                                            |
| `just e2e`       | Runs the ignored end-to-end tests against that broker           |
| `just kafka-secured-up` | Starts a second Kafka with SASL and ACLs (`localhost:19093`) |
| `just e2e-secured` | Runs the end-to-end tests that need the secured broker        |
| `just hooks`     | Optional, once per clone: run CI's lint and test steps before a commit that touches code |

CI enforces the same lint gate:

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
```

### End-to-end tests

```sh
just kafka-up
just e2e        # cargo test --test e2e -- --ignored
just kafka-down
```

These tests are marked `#[ignore]` so a plain `cargo test` needs no broker.

## Commits

Use [Conventional Commits](https://www.conventionalcommits.org/), for example
`feat(replay): preserve partition on replay` or `fix(capture): handle empty
headers`.

## Pull requests

- One topic per PR. Keep unrelated cleanups out.
- Add or update tests for the behaviour you change.
- Add an entry under `## [Unreleased]` in `CHANGELOG.md` for user-visible changes.
- Make sure `just check` passes. Run `just e2e` if you touched capture or
  replay, and `just e2e-secured` as well if you touched `src/kafka/`.

## Capture format

The capture file format is specified in [`docs/format.md`](docs/format.md).
Any change to it needs an ADR in [`docs/adr/`](docs/adr/) and must keep
existing captures readable.

## Conduct and security

See [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md). Report vulnerabilities as
described in [SECURITY.md](SECURITY.md), not in public issues.
