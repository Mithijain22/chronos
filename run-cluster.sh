#!/usr/bin/env bash
# Boots a real 5-node Chronos cluster, each node as its own JVM process, plus a
# control server that serves the dashboard and lets the dashboard's "kill" button
# do a literal process kill. Open http://localhost:9000 once this prints "listening".
#
# Env overrides: NODE_COUNT (default 5), BASE_PORT (default 8081), CONTROL_PORT (default 9000)
set -euo pipefail
cd "$(dirname "$0")"
if [ ! -d out ]; then ./build.sh; fi

NODE_COUNT="${NODE_COUNT:-5}"
BASE_PORT="${BASE_PORT:-8081}"
CONTROL_PORT="${CONTROL_PORT:-9000}"

rm -rf data
mkdir -p data

echo "Starting $NODE_COUNT-node Chronos cluster (ports $BASE_PORT..$((BASE_PORT+NODE_COUNT-1))), control/dashboard on $CONTROL_PORT"
exec java -cp out com.chronos.control.ControlServer \
  --controlPort="$CONTROL_PORT" \
  --nodeCount="$NODE_COUNT" \
  --basePort="$BASE_PORT" \
  --webDir=web \
  --dataDir=data \
  --classpath=out
