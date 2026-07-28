#!/usr/bin/env bash
# Starts one worker process. Run this multiple times (in separate terminals, or with
# different --id) to get a real worker pool. Defaults assume the 5-node cluster from
# run-cluster.sh with its default ports.
set -euo pipefail
cd "$(dirname "$0")"
if [ ! -d out ]; then ./build.sh; fi

WORKER_ID="${1:-worker-$RANDOM}"
NODES="${NODES:-http://localhost:8081,http://localhost:8082,http://localhost:8083,http://localhost:8084,http://localhost:8085}"

echo "Starting worker '$WORKER_ID' against nodes: $NODES"
exec java -cp out com.chronos.worker.WorkerMain --id="$WORKER_ID" --nodes="$NODES"
