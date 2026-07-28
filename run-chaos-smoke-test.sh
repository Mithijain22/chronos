#!/usr/bin/env bash
# Runs the end-to-end chaos suite against a REAL multi-process deployment: spawns an
# actual 5-node cluster (separate JVMs) plus real worker processes, kills/partitions/heals
# them over real HTTP/sockets, and asserts the same safety properties as the in-memory
# ChaosTest suite. This is what proves the "distributed" claim is honest, per the build
# plan's Phase 9 requirement (the whole chaos suite re-verified against a real deployment,
# not just the fast in-process harness).
#
# Uses its own port range (8091-8095, control on 9010) and data dir (data-smoke/) so it
# won't collide with a manually-running `./run-cluster.sh` demo.
set -euo pipefail
cd "$(dirname "$0")"
if [ ! -d out ]; then ./build.sh; fi
rm -rf data-smoke*
java -cp out com.chronos.chaos.ChaosSmokeTest
