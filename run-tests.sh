#!/usr/bin/env bash
# Runs the full correctness test suite (Phases 1-6, plus log compaction/snapshotting):
# persistence, election (incl. a 100-iteration randomized-timing stress run), replication,
# chaos/safety, log compaction/snapshotting (incl. InstallSnapshot), and the job layer's
# fencing-token idempotency test. No JUnit -- see MiniTest for why.
set -euo pipefail
cd "$(dirname "$0")"
if [ ! -d out ]; then ./build.sh; fi

FAIL=0
run() {
  echo
  echo "=================================================================="
  echo "Running $1"
  echo "=================================================================="
  java -cp out "$1" || FAIL=1
}

run com.chronos.raft.test.LogTest
run com.chronos.raft.test.ElectionTest
run com.chronos.raft.test.ReplicationTest
run com.chronos.raft.test.ChaosTest
run com.chronos.raft.test.SnapshotTest
run com.chronos.job.JobLayerTest

echo
if [ "$FAIL" -eq 0 ]; then
  echo "ALL SUITES PASSED"
else
  echo "SOME SUITES FAILED -- see output above"
  exit 1
fi
