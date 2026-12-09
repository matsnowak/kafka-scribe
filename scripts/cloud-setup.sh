#!/usr/bin/env bash
# Prepares a Claude Code cloud session for this repository.
#
# Runs from the SessionStart hook in .claude/settings.json and does nothing
# outside the cloud. The cloud image already ships Rust, cmake, a C toolchain,
# Docker and jq; the only thing missing is `just`.
set -euo pipefail

[ "${CLAUDE_CODE_REMOTE:-}" = "true" ] || exit 0

if ! command -v just >/dev/null 2>&1; then
    if command -v apt-get >/dev/null 2>&1; then
        apt-get install -y --no-install-recommends just >/dev/null 2>&1 \
            || cargo install just --locked --quiet
    else
        cargo install just --locked --quiet
    fi
fi

echo "kafka-scribe: run 'just check' for unit tests, 'just kafka-up && just e2e' for end-to-end tests."
