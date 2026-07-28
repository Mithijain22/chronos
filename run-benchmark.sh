#!/usr/bin/env bash
# Runs the throughput/latency benchmark against a REAL 5-node multi-process cluster
# (its own port range, 8101-8105, control on 9020, so it won't collide with a manually
# running ./run-cluster.sh or ./run-chaos-smoke-test.sh). Takes roughly 1-2 minutes.
set -euo pipefail
cd "$(dirname "$0")"
if [ ! -d out ]; then ./build.sh; fi
rm -rf data-bench*
java -cp out com.chronos.bench.BenchmarkTool
