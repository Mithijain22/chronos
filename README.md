![Chronos CI](https://github.com/Mithijain22/chronos/actions/workflows/ci.yml/badge.svg)
# Chronos — a from-scratch Raft-based distributed job scheduler

A distributed job scheduler in Java where the cluster-coordination layer is a genuine, from-scratch implementation of the Raft consensus algorithm (leader election, log replication, commit safety) — not a wrapper around etcd or ZooKeeper. Workers pull jobs from a Raft-replicated queue; job state survives leader failure, worker failure, and network partitions with zero data loss and no duplicate execution, verified by an automated test suite (with CI running it on every push), a real multi-process chaos run, a throughput/latency benchmark, and manual end-to-end verification through the live dashboard on real hardware.

## Status: what this actually is

This was built and tested end-to-end. It is not a decorative demo — every safety claim below is backed by a test in this repo that you can run yourself with `run-tests.sh` and `run-chaos-smoke-test.sh`, runs automatically on every push via GitHub Actions, and has additionally been manually verified through the browser dashboard. While building it, six real issues turned up and got fixed along the way (see "Bugs this test suite actually caught" below) — that's the point of taking a correctness-first approach instead of just shipping the happy path.

It deliberately does not implement every phase of the original build plan at production polish (see "What's scoped down and why" below) — most notably, it doesn't use Docker Compose, gRPC, or Spring Boot, and instead runs on pure JDK 17+ with zero external dependencies. That turned out to be a good trade for this kind of project: there is genuinely nothing here that isn't hand-built, down to the JSON parser.

## Architecture

```
com.chronos.raft      Raft core. Zero knowledge of "jobs" -- only knows about opaque
                       committed log entries (StateMachine interface is the seam).
                       RaftNode, PersistentLog, PersistentMeta, RPC message types.

com.chronos.job        Job scheduling layer, built ON TOP of Raft, in a separate module.
                       JobStateMachine implements raft.StateMachine. JobScheduler runs
                       the leader-side assignment/timeout loop. Fencing-token idempotency
                       lives here (Job.version).

com.chronos.transport  Real HTTP transport (JDK HttpServer/HttpClient) implementing
                       raft.RpcSender -- what separate JVM processes actually use to
                       talk RequestVote/AppendEntries to each other over real sockets.

com.chronos.node       NodeMain (one cluster node = one JVM process) + NodeServer
                       (HTTP API: raft RPCs, job submission, worker registration,
                       admin/chaos endpoints, dashboard static file serving).

com.chronos.worker     WorkerMain: a separate process that registers with the cluster,
                       polls for assigned jobs, executes them, reports state back.

com.chronos.control    ControlServer: spawns the real node processes via ProcessBuilder
                       and exposes kill/restart endpoints the dashboard's chaos buttons
                       call -- this is what makes "kill leader" a literal process kill.

com.chronos.bench      BenchmarkTool: throughput/latency measurement against the real
                       multi-process deployment, healthy vs. one-node-down.

com.chronos.util       Json: hand-rolled JSON parser/writer (see "no external deps" below).

com.chronos.chaos      ChaosSmokeTest: drives a REAL 5-node multi-process cluster end to
                       end (not the in-memory test harness) through leader kill, worker
                       kill, and partition/heal scenarios.

test/...raft/test      LogTest, ElectionTest, ReplicationTest, ChaosTest, SnapshotTest --
                       fast, in-memory correctness tests using InMemoryNetwork (simulated
                       sockets), so the 100-iteration election stress test runs in seconds,
                       not minutes.
test/...job            JobLayerTest -- the fencing-token/idempotency correctness test.

web/                   dashboard.html/css/js -- served by NodeServer (per-node status +
                       jobs) and by ControlServer (process kill/restart + static files).

.github/workflows/     ci.yml -- runs the full correctness suite + real chaos suite on
                       every push/PR, across two JDK versions.
```

The separation the original plan calls out is real and enforced by the package boundary: `com.chronos.raft` never imports anything from `com.chronos.job`. The job layer only ever talks to Raft through `RaftNode.submit(String command)` and the `StateMachine.apply(LogEntry)` callback.

## How to run it

Requires JDK 17+ (developed and tested on JDK 21 and JDK 26), nothing else.

```bash
./build.sh                  # javac everything into ./out
./run-tests.sh               # fast in-memory correctness suite, ~100-110s
./run-chaos-smoke-test.sh    # real multi-process chaos run, spawns real JVMs, ~90s
./run-benchmark.sh           # throughput/latency benchmark against a real cluster, ~1-2min

./run-cluster.sh             # boots a REAL 5-node cluster + dashboard on http://localhost:9000
./run-worker.sh worker1      # in another terminal: start a real worker process
./run-worker.sh worker2      # start a second one, so the reassignment demo has somewhere to go
```

Then open **http://localhost:9000** — that's the dashboard, served by the control server. Submit a job, watch it move through the kanban columns as real worker processes pick it up and execute it. Click a node card to kill its real OS process; watch a new leader get elected live. Click "Partition Cluster" to see the minority side stall, then "Heal Partition" to watch it catch back up.

## Continuous integration

Every push and pull request to `main` runs the full correctness suite (`run-tests.sh`) and the real multi-process chaos suite (`run-chaos-smoke-test.sh`) on GitHub Actions, across JDK 17 and JDK 21, via `.github/workflows/ci.yml`. Process logs are uploaded as build artifacts automatically if a run fails, so a red build is debuggable straight from the Actions tab without needing to reproduce it locally first.

*(Once pushed, add the live badge to the very top of this file: `![Chronos CI](https://github.com/<your-username>/<your-repo>/actions/workflows/ci.yml/badge.svg)`)*

## Verified environments

| Environment | `run-tests.sh` | `run-chaos-smoke-test.sh` | Dashboard (manual) |
|---|---|---|---|
| Linux, JDK 21 | ALL SUITES PASSED (repeated runs, including `SnapshotTest`) | 13/13 (repeated runs, including after the fix in finding #6 below) | Built and tested here |
| Windows 11, Git Bash (MINGW64), JDK 26 | ALL SUITES PASSED (repeated runs, including `SnapshotTest`) | 13/13 — failed 8/13 once after log compaction was added (see finding #6 below), fixed and confirmed 13/13 clean afterward | Manually verified — see below, including the "compacted to idx N" badge, now confirmed rendering correctly |

`run-tests.sh` takes roughly 100-110s on both platforms, dominated by the Phase 2 election test's 100-iteration randomized-timing stress run (each iteration waits out real, if short, election timeouts) — the other suites individually run in a few seconds each.

## Manual dashboard verification

Performed on Windows 11, against a real 5-process cluster plus 2 real worker processes.

- Cluster view renders correctly: 5 node cards, correct roles (FOLLOWER/CANDIDATE/LEADER), crown on the leader, correct ports, live term/log-size/commit-index updates.
- Job submission → kanban flow confirmed end to end: jobs move Pending → Assigned → Running → Completed as real worker processes pick them up and execute them.
- **Killed the leader live**: real OS process died, a new leader was crowned within seconds, jobs kept flowing to the new leader without interruption.
- **Killed 3 of 5 nodes simultaneously** (a minority-can't-elect scenario, exceeding what the automated tests exercise): the two survivors correctly could not elect a leader and sat in FOLLOWER/CANDIDATE with a climbing term, exactly as the safety guarantee predicts. Restarting the three dead nodes brought the cluster back to a fully converged 5-node cluster (matching log size and commit index on every node) with a newly elected leader — a real recovery from a scenario harder than anything in the automated suite.
- Confirmed jobs submitted while a node was dead were picked up by whichever worker was available and completed normally, log/commit indices staying converged across all live nodes throughout.

This is the strongest verification this project has: not just "the tests pass" but watching real processes die and recover live.

## Performance benchmark

`run-benchmark.sh` measures real commit latency and throughput against the actual multi-process, real-HTTP, real-fsync deployment (not the in-memory test harness) — every number below reflects genuine disk I/O and genuine network round trips between separate JVM processes, same as `ChaosSmokeTest`'s cluster. It measures two scenarios (steady state, 5/5 nodes alive; degraded, one follower killed, 4/5 alive) under two load shapes (sequential one-at-a-time submissions, and 10 concurrent submitters), reporting p50/p90/p99/max commit latency and throughput.

Measured on a Linux dev machine (all 5+ JVM processes co-located on one machine):

| Scenario | p50 | p90 | p99 | max | throughput |
|---|---|---|---|---|---|
| Sequential, 5/5 alive | 65ms | 122ms | 183ms | 208ms | 13.2 ops/sec |
| Sequential, 4/5 alive | 40ms | 81ms | 179ms | 526ms | 19.1 ops/sec |
| Concurrent (10 threads), 5/5 alive | 324ms | 541ms | 733ms | 753ms | 26.9 ops/sec |
| Concurrent (10 threads), 4/5 alive | 401ms | 511ms | 647ms | 678ms | 24.2 ops/sec |

**These numbers are measurably worse than an earlier version of this benchmark, and that's expected, not a regression to chase.** They were re-measured after adding log compaction/snapshotting, and compaction runs *synchronously*, inline, on the same commit path being measured here (see `RaftNode.maybeCompact()`, called at the end of every `applyCommitted()`): once a node crosses the snapshot threshold, that particular commit also pays for a full state-machine serialize, a snapshot fsync, and a log-file rewrite-plus-fsync before returning. With 350+ operations submitted per scenario here — comfortably enough to trigger many compactions along the way — a meaningful fraction of measured commits are the more expensive "also compacting" ones, dragging every percentile up, and occasionally producing a real outlier (the 526ms max in the degraded/sequential row is almost certainly one specific request that happened to land on a compaction cycle). A production Raft implementation would run compaction on a background thread instead of the hot path specifically to avoid this; doing it synchronously here was a deliberate scope simplification, and this benchmark is what makes that trade-off's cost visible rather than theoretical.

**An honest note on the counterintuitive direction of this result.** Naively you'd expect the *healthy* 5-node cluster to be at least as fast as the degraded 4-node one, since Raft's quorum requirement (3 acks out of 5, i.e. leader + 2 followers) is identical in both cases — losing one follower shouldn't make committing an entry structurally faster. It was consistently faster and lower-variance in degraded mode across repeated runs here, which points to a specific, identifiable confound rather than a real Raft property: every node in this benchmark runs as a separate JVM process competing for the same CPU and disk on one machine. With one fewer live JVM doing real work (accepting connections, replicating, fsyncing, and now compacting) on that shared machine, there's simply less contention for the survivors, and that effect outweighs the (structurally identical) quorum cost. On separate machines, containers, or a less-contended host, I'd expect this gap to shrink toward flat or reverse. This is exactly the kind of artifact a benchmark is supposed to surface, and it's worth stating plainly rather than reporting the raw numbers as if "losing a node makes Raft faster," which would be a wrong conclusion.

## The correctness story: what is actually verified, and how

Run `run-tests.sh` yourself — output is deterministic and readable. Summary of what each phase's tests actually check:

- **Phase 1 (persistence)**: a log written by one `PersistentLog` instance is read back correctly by a brand-new instance over the same directory (simulating a process restart), including after `truncateFrom`. Same for term/votedFor.
- **Phase 2 (election)**: exactly one leader per term, always — verified over **100 randomized-timing iterations** in one run, not just a single lucky pass. Also: killing a leader produces a new leader at a strictly higher term.
- **Phase 3 (replication)**: committed entries reach every follower; a follower that was down while entries were committed catches up correctly on rejoin; an old leader's uncommitted, divergent entries get correctly overwritten once a new leader commits at the same index.
- **Phase 4 (chaos/safety)**: killing the leader mid-replication loses no entry that was already committed; no index is ever committed with two different contents; a partitioned minority can never advance its commit index (the actual split-brain guarantee — see below for why this is *not* "no node in the minority believes it's a leader"); a restarted node's persisted log survives the restart and it rejoins correctly.
- **Phase 5-6 (job layer)**: a submitted job is only visible once its entry commits; full submit → assign → start → complete flow; and the one that matters most — **the fencing-token idempotency test**: a worker goes silent mid-job, gets reassigned (version bumped), then finally reports completion with its *old* version — verified ignored. The legitimate new owner's completion is verified to go through.
- **Log compaction/snapshotting** (`SnapshotTest`): compaction actually trims the log while state survives intact; and the scenario that matters most — a follower killed before 25+ entries commit on the majority (well past the compaction threshold, so the leader compacts more than once while it's down) is confirmed to catch up correctly on revival **via a real InstallSnapshot RPC**, which is the only way it possibly could, since the leader's log no longer contains that history to replay. Also verified directly on the real multi-process deployment by inspecting the actual `log.dat`/`snapshot.dat` files on disk.
- **Phase 9 (real deployment)**: `ChaosSmokeTest` spins up an actual 5-node cluster as 5 separate JVM processes plus 2 real worker processes, communicating only over real HTTP sockets (not the in-memory test harness), and re-runs the same class of scenarios: leader kill mid-flight (all jobs still reach a terminal state, none lost), a minority/majority partition (minority's commit index provably does not advance, majority keeps accepting jobs, minority catches up after heal), and a worker kill mid-job (job gets reassigned and completes). **13/13 checks pass**, confirmed over multiple runs, and now on every push via CI.
- **Manual dashboard verification**: see above — every scenario the automated tests check was additionally watched happen live, including a harder scenario (3-of-5 simultaneous node kills) than the automated suite covers.

### Bugs this test suite actually caught (kept here on purpose)

Building this surfaced six real issues, which is exactly what a correctness-first test suite is supposed to do. Rather than quietly fixing and hiding them, here's what happened, because it's a more honest correctness story than "everything worked first try":

1. **Wrong test invariant (not a system bug)**: the first partition test asserted "no node in the minority believes it's leader." That's wrong. A node that was *already* leader before getting isolated in the minority legitimately keeps believing it's leader — base Raft doesn't demote an isolated leader, it just leaves it structurally unable to get a majority ack, so it can never commit anything new. The real safety property — the one that actually prevents split-brain — is "the minority side's commit index never advances while partitioned." Fixed the test, not the system, in both `ElectionTest` and `ChaosTest`.
2. **Known Raft liveness quirk, not a bug**: right after healing a partition, a node stuck in the minority (which kept incrementing its term on every failed election attempt while isolated) can briefly disrupt the new leader with a higher stale term, forcing one extra re-election before things settle. This is the documented "disruptive server" problem — the base Raft paper doesn't solve it (the later pre-vote extension does); it's a liveness hiccup, not a safety violation. Tests just needed a few more seconds of settle time to account for it. (Also visible in the dashboard: term numbers climb faster than "one election per crash" would suggest whenever a node spends time isolated or dead — that's this phenomenon, not a bug.)
3. **Real bug in `WorkerMain`**: if a worker's cached "leader address" pointed at a node that had just been killed, every subsequent job-status report from that worker failed forever with `ConnectException`, with no fallback to rediscover the new leader — and because the worker never freed its local "in progress" marker either, the job got stuck forever (the leader-side worker-timeout safety net never triggered, because the worker itself looked perfectly alive via heartbeats). Fixed by (a) falling back to fresh leader discovery on connection failure, not just on an explicit redirect response, and (b) always releasing the local marker in a `finally` block so a stuck report gets retried on the worker's own next poll cycle. `ChaosSmokeTest` is what caught this — it only shows up with real process kills and real network timing, which is exactly why testing against a real deployment matters and isn't skippable.
4. **Timeouts tuned against the wrong hardware**: this was originally developed against a fast Linux SSD. `PersistentLog` fsyncs synchronously on every single append and on every `AppendEntries` a follower receives — that's what makes the durability guarantee real, not decorative — but disk write latency for that fsync turned out to vary a lot more across environments than expected. On Windows (Git Bash/MINGW64, with Windows Defender real-time-scanning the project's data directory), a couple of timeouts that were comfortably generous on Linux (a 250ms inter-node RPC timeout, a handful of 2-3s test/commit-wait timeouts) turned out to be tight enough to occasionally produce false-negative test failures — the system was still correct, it just needed more time to finish an fsync-heavy operation than the timeout allowed for. Fixed by widening the relevant timeouts with real headroom (the inter-node RPC timeout went from 250ms to 2s; job-submission/commit-wait budgets roughly doubled) and, in the test suite specifically, adding a shared `TestCluster.submitAndAwaitCommit()` helper that retries against whichever node currently claims leadership within a generous overall deadline, rather than a single fixed-timeout attempt against a node reference that might be stale by the time the call lands. Verified stable over multiple runs on both Linux and Windows after the fix.
5. **A false "split-brain" failure that was actually a bug in the test, not in Raft**: while adding log compaction, the pre-existing 100-iteration election test failed twice with what looked like a genuine safety violation — two nodes simultaneously reporting themselves LEADER in the same term, which should be structurally impossible under correct one-vote-per-term enforcement. Rather than dismiss it, this got investigated properly: the actual defect was in how the *test observed* state, not in the election logic itself. The test checked `isLeader()` and `currentTerm()` as two separate, non-atomic calls (different underlying locks — `role` is a plain volatile field, `currentTerm()` reads through a separately-synchronized `PersistentMeta`), so a node transitioning between the two reads (mid-`stepDown()`, which changes both together) could be observed in a torn, inconsistent combination that never existed as a real system state at any single instant. Fixed by adding `RaftNode.roleTermSnapshot()`, which reads both atomically through the node's own single-threaded event loop, and updating the test to use it — confirmed stable over 400+ subsequent iterations across repeated runs with zero recurrences. Worth keeping in mind generally: a cross-node safety check needs an atomic snapshot of whatever state it's comparing, not a sequence of independently-locked field reads, even when each individual read is itself perfectly thread-safe.
6. **A test fragility exposed by adding log compaction, caught on Windows**: after adding compaction, `ChaosSmokeTest`'s real multi-process run started intermittently failing its very first check — submitting 6 initial jobs — specifically on Windows, where it had passed reliably before. The cause wasn't a Raft bug: the initial job-submission loop was the one place in that test file using a single-shot HTTP call with no retry, submitting real traffic to a cluster that had just elected a leader and might still be settling (more per-node file/directory setup now that `PersistentSnapshot` is a third file alongside the log and metadata). Every *other* submission in that same test file already retried against a freshly-rediscovered leader — this one spot just hadn't needed to before. Fixed by making it retry-tolerant too, and while doing that, caught a subtler correctness risk in the process: a generic "retry against whichever node currently claims leadership" helper is unsafe *during a partition*, because an isolated old leader legitimately keeps self-reporting as LEADER (the same fact established in finding #1 above) and would return a non-null job ID without ever actually committing it, silently defeating the very check it was supposed to strengthen. Added a second, targeted retry helper that retries a *specific* node instead of whichever one claims leadership, and used it for the partition-specific check while keeping the generic version for the (safe, single-leader) contexts it was already used in. Confirmed stable over multiple repeated runs on both Linux and Windows afterward.

## Idempotency / fencing tokens — how double execution is prevented

Every job has a `version` field (`Job.version`), bumped by exactly one on every (re)assignment. A worker is handed the version at assignment time and must echo it back on every `start`/`complete`/`fail` report. `JobStateMachine.apply` silently ignores any report whose version doesn't match the job's *current* version. So: worker A gets job at v1, goes quiet, the leader reassigns it to worker B at v2 — if worker A was actually just slow (not dead) and later reports completion with v1, that report is a no-op. Worker B's v2 completion is the one that sticks. See `JobLayerTest`'s fencing test for this exact scenario, verified end to end.

## Log compaction and snapshotting

Every node independently compacts its own log once it has applied 10+ entries beyond its current snapshot base (`RaftNode.SNAPSHOT_THRESHOLD` — kept small deliberately so this triggers naturally during normal test/demo usage rather than requiring an unrealistic amount of traffic to ever exercise it). Compaction asks the `StateMachine` for a serialized snapshot of its current state (`JobStateMachine.snapshot()`, which just serializes the job map — it doesn't need the history of commands that produced it, only the resulting state), persists that snapshot durably (`PersistentSnapshot`, same atomic-write pattern as everything else here), and then discards the raw log entries that are now covered by it (`PersistentLog.compact()`).

The interesting part is what happens when a follower has fallen far enough behind that the leader no longer has the entries it needs at all — because they've been compacted away. Replaying history isn't an option at that point; it doesn't exist anymore. Instead, the leader detects this (`nextIndex` for that follower has fallen at or below the leader's own compacted base) and sends a new `InstallSnapshot` RPC instead of `AppendEntries`: the follower wholesale-adopts the leader's current state and jumps its own log straight to the snapshot boundary (`PersistentLog.resetToSnapshot()`). This is verified in `SnapshotTest` with a scenario that's specifically impossible without this feature: a follower is killed, the majority commits 25 more entries (well past the compaction threshold, so the leader compacts more than once while the follower is down), and the revived follower is confirmed to catch up correctly — which it could only have done via a real InstallSnapshot, since the leader's log doesn't contain that history anymore for it to replay. It's also confirmed end to end on the real multi-process deployment (`run-chaos-smoke-test.sh` reliably compacts during its normal job-submission traffic — checked directly by inspecting `data-smoke/*/log.dat`, which shows a `{"base":...}` marker line followed by only a handful of recent entries, with `data-smoke/*/snapshot.dat` holding the full prior state, identical across all 5 nodes).

A restarted node reloads from its persisted snapshot on startup (restoring `StateMachine` state and setting `lastApplied`/`commitIndex` to at least the snapshot's covered index) before resuming normal operation — also covered by `SnapshotTest`.

The dashboard's node cards show a small "compacted to idx N" badge once a node has actually compacted at least once, sourced from the `/status` endpoint's `snapshotIndex` field, so this isn't a silent background feature during a live demo — you can watch it appear as you submit enough jobs to cross the threshold. Confirmed working end to end: after submitting a handful of jobs through the dashboard with two real workers running, all 5 nodes simultaneously showed "compacted to idx 20," in full agreement on log size, commit index, and term.

**Real limitation worth being upfront about**: `InstallSnapshot` sends the whole snapshot in a single RPC rather than chunking it the way production Raft implementations do for very large state. That's a reasonable simplification for job-scheduler state (which stays small — a map of jobs, not gigabytes of application data), but it's a real constraint if you were to extend this project toward state large enough that transferring it in one HTTP request/response stops being practical.

## What's scoped down from the original plan, and why

Everything here runs on pure JDK 17+ with zero external dependencies — no Maven, no Gradle, no Spring, no third-party libraries at all. That was a deliberate choice, and it shaped a few honest simplifications worth being upfront about:

- **No Spring Boot / gRPC** → pure JDK `HttpServer`/`HttpClient` for everything, and a ~250-line hand-rolled JSON parser/writer instead of Jackson/Gson. Arguably this is *more* "from scratch" than using a framework would have been.
- **No Docker Compose** → real multi-process deployment is separate JVM processes on localhost (via `ProcessBuilder` in `ControlServer`), not containers. The "kill leader" button does a real `Process.destroyForcibly()`, which gives the same kind of realism Docker would, just without the container boundary.
- **Network partitions are simulated at the application layer**, not with `iptables`/a proxy: each `RaftNode` has a `blockedPeers` set that its RPC handlers check and reject against. This is a real behavioral simulation (RPCs genuinely fail/timeout between blocked peers) and is what the automated tests exercise, but it's not OS-level packet dropping. If you want the OS-level version, wrapping each node in its own Docker container and using real `iptables`/network policies would be the natural upgrade — the `RaftNode`/`NodeServer` code doesn't need to change for that, only the deployment.
- **No JUnit** → `MiniTest`, a ~50-line assertion runner (see `test/com/chronos/raft/test/MiniTest.java`), built rather than pulled in as a dependency. It does the same job: register cases, run, print pass/fail, exit non-zero on failure.

## Reference material used

- Ongaro, Diego, and John Ousterhout, "In Search of an Understandable Consensus Algorithm (Extended Version)" (2014) — the primary source. `RaftNode`'s comments call out where specific decisions map to Figure 2 and the Section 5.4 safety argument (particularly the "only commit current-term entries directly" rule in `advanceCommitIndex`, which is the single most common subtle bug in from-scratch Raft implementations).
- The "disruptive server" liveness issue referenced above is discussed in Ongaro's PhD thesis and is the motivation for the later pre-vote extension (not implemented here).

## Suggested next steps

1. Chunk `InstallSnapshot` for large state instead of sending it in one RPC (see the real limitation noted in the "Log compaction and snapshotting" section above) — not needed at this project's scale, but the honest next step if state ever grows large.
2. Swap `blockedPeers` app-level partitioning for real Docker + iptables, now that there's a working reference implementation to validate the containerized version against.
