#!/bin/bash
set -euo pipefail

NODE_BIN=./node
DATASTORE_BIN=./DataStore
LOGSTORE_BIN=./LogStore

BASE_SKELETON_PORT=8000
BASE_COLLECTOR_PORT=7000

DATASTORE_ADDR="127.0.0.1:9001"
LOGSTORE_ADDR="127.0.0.1:9000"

RUN_TIME=60   # seconds per topology

cleanup() {
    echo "[cleanup] stopping all processes"
    for pid in "${PIDS[@]:-}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    PIDS=()
}

trap cleanup EXIT SIGINT SIGTERM

run_topology() {
    local IDS=("$@")
    local N=${#IDS[@]}

    echo "Running topology: ${IDS[*]}"

    PIDS=()

    RUN_ID=$(date +%s)
    RUN_DIR="run_${RUN_ID}"
    mkdir -p "$RUN_DIR"

    # start DataStore 
    "$DATASTORE_BIN" "$DATASTORE_ADDR" "$RUN_DIR/data.dat" &
    PIDS+=($!)

    # start LogStore
    "$LOGSTORE_BIN" "$LOGSTORE_ADDR" "$RUN_DIR/log.dat" &
    PIDS+=($!)

    sleep 1

    # start nodes
    for ((i=0; i<N; i++)); do
        ID=${IDS[i]}

        LEFT_ID=${IDS[(i-1+N)%N]}
        RIGHT_ID=${IDS[(i+1)%N]}

        SKELETON_ADDR="127.0.0.1:$((BASE_SKELETON_PORT + ID))"
        LEFT_ADDR="127.0.0.1:$((BASE_SKELETON_PORT + LEFT_ID))"
        RIGHT_ADDR="127.0.0.1:$((BASE_SKELETON_PORT + RIGHT_ID))"
        COLLECTOR_ADDR="127.0.0.1:$((BASE_COLLECTOR_PORT + ID))"

        echo "Starting node $ID"
        echo "  skeleton : $SKELETON_ADDR"
        echo "  left     : $LEFT_ADDR"
        echo "  right    : $RIGHT_ADDR"

        "$NODE_BIN" \
            --id "$ID" \
            --skeleton "$SKELETON_ADDR" \
            --left "$LEFT_ADDR" \
            --right "$RIGHT_ADDR" \
            --logstore "$LOGSTORE_ADDR" \
            --datastore "$DATASTORE_ADDR" \
            --collector "$COLLECTOR_ADDR" &

        PIDS+=($!)
    done

    sleep "$RUN_TIME"

    cleanup
    echo "[done] topology finished"
    echo
}

while read -r line; do
    [[ -z "$line" ]] && continue
    IFS=',' read -ra IDS <<< "$line"
    run_topology "${IDS[@]}"
done < topology