---
name: release
description: Prepare and cut a kafka-scribe release: choose the version, update CHANGELOG.md and Cargo.toml, verify, dry-run the release build, then tag. Use when asked to release, tag, publish a version or prepare release notes. Tagging and publishing are done only after the maintainer confirms.
---

# Cut a release

A release is a `vX.Y.Z` tag on `master`. The `Release` workflow turns the tag
into a GitHub release with `kscribe` archives and SHA-256 checksums for Linux
x86_64, Linux aarch64 and macOS arm64.

## 1. Preconditions

- `master` is green in CI and contains everything meant for the release.
- The working tree is clean and matches `origin/master`.

## 2. Version and changelog

1. Pick the version by Semantic Versioning. Before 1.0, a change that breaks
   the CLI or the capture format bumps the minor version.
2. In `CHANGELOG.md`, rename `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD`,
   add a new empty `## [Unreleased]` above it, and update the link references
   at the bottom. The release job fails if the section for the tag is missing.
3. Set `version` in `Cargo.toml`, then run `cargo check` so `Cargo.lock`
   follows.
4. Check that the README's install instructions name a version that will exist.

Open a pull request titled `chore(release): X.Y.Z` with only these changes.

## 3. Verify

Run the `verify` skill on the release branch. Then dry-run the build, which
produces the same archives as workflow artifacts and creates no release:

```bash
gh workflow run release.yml --ref <release-branch>
gh run watch "$(gh run list --workflow release.yml --limit 1 --json databaseId -q '.[0].databaseId')"
```

Download one artifact and run `./kscribe --version` if the platform matches.

## 4. Tag (needs the maintainer's go-ahead)

Tagging publishes. Ask first, then, after the release pull request is merged:

```bash
git checkout master && git pull --ff-only
git tag -a vX.Y.Z -m "kafka-scribe X.Y.Z"
git push origin vX.Y.Z
```

Watch the `Release` run and confirm the release page lists three archives and
three `.sha256` files.

## 5. After the release

- Publishing to crates.io is manual and irreversible: `cargo publish --dry-run`,
  then `cargo publish`, only when the maintainer asks for it.
- Close the milestone, if one was used.

## Lessons

- A dry run that builds is not proof that the binary runs. The first Linux build
  used the glibc target on `ubuntu-latest` and needed `GLIBC_2.38`, so it failed
  on Ubuntu 22.04, Debian 12 and RHEL 8/9. The workflow now ships static musl
  binaries (`setup-cross-toolchain-action` supplies musl gcc and g++, which
  librdkafka needs). After a dry run, download the artifact and run
  `kscribe --version` in old containers (`debian:11`, `ubuntu:20.04`,
  `almalinux:8`, `alpine:3`); `file kscribe` should say statically linked.
- For 0.1.0 the `Cargo.toml` version already matched, so the release pull
  request changed `CHANGELOG.md` only. Check before editing `Cargo.toml`.
- The first real tag (v0.1.0) needed no change to the workflow: the release
  was created from the changelog section and all three archives and checksums
  were attached. Check the result by downloading an archive, comparing its
  SHA-256 with the `.sha256` file and running `kscribe --version`.
- GitHub's macOS arm64 runners can be out of capacity. A job then sits in the
  queue for fifteen minutes and is cancelled with "The job was not acquired by
  Runner of type hosted". That is not a code failure: rerun it with
  `gh run rerun <run> --failed`. If it happens to the release run, the Linux
  archives are already attached and the rerun adds the macOS one.
- Notes for a first release describe what the tool does. Entries collected
  under "Unreleased" as fixes to code that was never released belong in the
  "Added" bullets of that release, not in a "Fixed" section.
- Before the dry run, round-trip a few hundred records through the test broker
  with the artifact itself, not with a local build: capture, replay into a
  second topic, capture again and compare.
