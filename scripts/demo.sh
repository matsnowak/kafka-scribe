#!/usr/bin/env bash
# A two-minute tour: fill a topic, capture it, look at it, replay it.
# Needs the broker from `docker compose up -d --wait` (or `just kafka-up`).
set -euo pipefail
cd "$(dirname "$0")/.."

export KSCRIBE_BROKERS="${KSCRIBE_BROKERS:-localhost:19092}"
kscribe() { cargo run --quiet --release -- "$@"; }
kafka() { docker compose exec -T kafka "/opt/kafka/bin/$1" --bootstrap-server localhost:9092 "${@:2}"; }
step() { printf '\n\033[1m$ %s\033[0m\n' "$*"; }

workdir="$(mktemp -d)"
suffix="$(date +%s)"
source_topic="orders-$suffix"
target_topic="orders-staging-$suffix"

kafka kafka-topics.sh --create --topic "$source_topic" --partitions 3 >/dev/null
kafka kafka-topics.sh --create --topic "$target_topic" --partitions 3 >/dev/null
for i in $(seq 1 200); do
    printf 'customer-%d\t{"order":%d,"status":"%s","total":%d}\n' \
        $((i % 12)) "$i" "$( ((i % 9 == 0)) && echo failed || echo paid)" $((i * 7 % 300))
done | kafka kafka-console-producer.sh --topic "$source_topic" \
    --property parse.key=true --property $'key.separator=\t'

step "kscribe capture $source_topic -o orders.jsonl"
kscribe capture "$source_topic" -o "$workdir/orders.jsonl"

step "head -n 2 orders.jsonl"
head -n 2 "$workdir/orders.jsonl"

step "kscribe stats orders.jsonl"
kscribe stats "$workdir/orders.jsonl"

step "jq -c 'select(.value | fromjson | .status == \"failed\")' orders.jsonl | kscribe replay - --topic $target_topic"
jq -c 'select(.value | fromjson | .status == "failed")' "$workdir/orders.jsonl" \
    | kscribe replay - --topic "$target_topic"

step "kscribe capture $target_topic | jq -r '[.partition, .key, .value] | @tsv' | head -n 5"
kscribe capture "$target_topic" --quiet | jq -r '[.partition, .key, .value] | @tsv' | head -n 5

printf '\nCapture kept in %s\n' "$workdir/orders.jsonl"
