# 0002. Analysis and transformation are left to grep and jq

Status: accepted (2026-12-09)

## Context

The prototype planned a JavaScript transformation engine, an interactive replay
mode, SQL and database back ends, and anomaly detection in `stats`. None of it
was built, and all of it duplicates tools that are already installed on the
machines where Kafka incidents get debugged.

## Decision

kscribe does three things: write captures, send captures, and summarize a
capture (`stats`). Selecting, editing and joining records is done by piping
JSON Lines through other programs. `capture` writes to standard output and
`replay` reads standard input so that this needs no temporary files.

Filters exist on `capture` only where they save real work: they run before
anything is written, which matters on a large topic.

## Consequences

- The tool stays small enough to audit before pointing it at production.
- A transformation is a `jq` program the user can test on a file first.
- Users who do not know `jq` have a steeper start. The README carries recipes.
- Loading captures into SQLite or DuckDB is a one-line import and is documented
  rather than built in.
