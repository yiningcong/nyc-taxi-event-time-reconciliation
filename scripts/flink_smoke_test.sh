#!/usr/bin/env bash
# Run the Flink job on a topic that already holds a replay plus a control
# message, then print what the job wrote to its two output topics.
#
# Usage: scripts/flink_smoke_test.sh [input-topic] [watermark-bound-ms] [seconds]
set -eu

cd "$(dirname "$0")/.."

TOPIC="${1:-taxi-pickups-smoke-3}"
BOUND_MS="${2:-30000}"
RUN_SECONDS="${3:-40}"

.venv-flink/bin/python flink/job.py \
    --input-topic "$TOPIC" \
    --watermark-bound-ms "$BOUND_MS" \
    --run-for-seconds "$RUN_SECONDS"

for OUTPUT in "$TOPIC-results" "$TOPIC-late"; do
    echo "--- $OUTPUT ---"
    docker exec taxi-kafka /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server localhost:9092 \
        --topic "$OUTPUT" \
        --from-beginning \
        --timeout-ms 8000 2>&1 | grep -v "KIP-848" || true
done
