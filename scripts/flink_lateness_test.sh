#!/usr/bin/env bash
# Send a few hand-made events through the Flink job, once with allowed
# lateness 0 and once with 5 minutes, to show what happens to a late event.
# Each run gets its own input topic.
#
# Usage: scripts/flink_lateness_test.sh
set -eu

cd "$(dirname "$0")/.."

BOUND_MS=30000
RUN_ID="$(date +%s)"
INPUT_TOPIC=""

event() {
    printf '{"schema_version":1,"event_id":"%s","pickup_location_id":7,"event_time_ms":%s,"artificial_delay_ms":0,"scheduled_arrival_offset_ms":0,"replay_sequence":%s}\n' \
        "$1" "$2" "$3"
}

control() {
    printf '{"schema_version":1,"record_type":"control","event_id":"control:advance-watermark","event_time_ms":%s}\n' \
        "$1"
}

send() {
    docker exec -i taxi-kafka /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server localhost:9092 --topic "$INPUT_TOPIC" <<< "$1" >/dev/null 2>&1
    sleep 1
}

print_topic() {
    echo "--- $1 ---"
    docker exec taxi-kafka /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server localhost:9092 --topic "$1" \
        --from-beginning --timeout-ms 5000 2>&1 | grep -v "KIP-848" || true
}

wait_until_reading() {
    local attempt log
    for attempt in $(seq 1 60); do
        log=$(ls results/logs/flink/flink-*-python-*.log 2>/dev/null | head -n 1)
        if [ -n "$log" ] && grep -q "Assigning splits to readers" "$log"; then
            # The Python workers finish starting shortly after this point.
            sleep 2
            return
        fi
        sleep 1
    done
    echo "Flink did not start reading within 60 seconds" >&2
    exit 1
}

run_job() {
    local lateness_ms="$1" label="$2" job_pid
    echo "=== allowed lateness: $lateness_ms ms ==="
    INPUT_TOPIC="flink-lateness-$RUN_ID-$label"
    docker exec taxi-kafka /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --create --topic "$INPUT_TOPIC" \
        --partitions 1 --replication-factor 1 \
        --config message.timestamp.type=LogAppendTime >/dev/null
    # Each run rewrites Flink's log, so remove the previous one before waiting.
    rm -f results/logs/flink/flink-*-python-*.log
    .venv-flink/bin/python flink/job.py \
        --input-topic "$INPUT_TOPIC" \
        --watermark-bound-ms "$BOUND_MS" \
        --allowed-lateness-ms "$lateness_ms" \
        --max-runtime-seconds 120 &
    job_pid=$!
    wait_until_reading

    # The windows are 05:15-05:30 and 05:30-05:45.
    send "$(event t1 1705986960000 1)" # 05:16:00
    send "$(event t2 1705987860000 2)" # 05:31:00; moves the watermark past 05:30
    send "$(event t3 1705986990000 3)" # 05:16:30; its window is already published
    send "$(event t4 1705988400000 4)" # 05:40:00
    send "$(control 1706072400000)"    # next day; publishes every open window
    send "$(event t5 1705987020000 5)" # 05:17:00; the watermark is now a day ahead
    sleep 5

    kill -TERM "$job_pid" || true
    wait "$job_pid" || true
    print_topic "$INPUT_TOPIC-results"
    print_topic "$INPUT_TOPIC-late"
}

run_job 0 l0
run_job 300000 l300000
