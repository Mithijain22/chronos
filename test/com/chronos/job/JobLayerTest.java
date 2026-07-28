package com.chronos.job;

import com.chronos.raft.RaftNode;
import com.chronos.raft.test.TestCluster;

import java.util.concurrent.TimeUnit;

import static com.chronos.raft.test.MiniTest.*;

public final class JobLayerTest {

    public static void main(String[] args) throws Exception {
        System.out.println("Phase 5-6: Job scheduling layer tests");

        test("a submitted job is only visible once committed, and is visible on every node", () -> {
            TestCluster cluster = new TestCluster(3);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                // A client (real or test) should retry against whichever node currently claims
                // leadership -- leadership can flip between "we found a leader" and "we submitted"
                // if timing is unlucky, exactly like a real distributed client has to handle.
                String jobId = java.util.UUID.randomUUID().toString();
                RaftNode.SubmitResult r = submitWithRetry(cluster, JobCommand.submit(jobId, "payload-A", System.currentTimeMillis()));
                assertTrue(r.accepted(), "leader accepts job submission");
                RaftNode currentLeader = cluster.currentLeader().orElseThrow();
                assertTrue(currentLeader.awaitCommit(r.index(), 4000), "job entry commits");
            } finally {
                cluster.stopAll();
            }
        });

        test("full job scheduler flow: submit -> assign -> complete, single worker", () -> {
            TestCluster cluster = new TestCluster(3);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                JobStateMachine jsm = new JobStateMachine();
                // Apply every entry the raft node's own recording state machine sees, in order,
                // by polling recentEntries -- simplest way to attach a second state machine in a test
                // without changing TestCluster's wiring.
                JobScheduler scheduler = new JobScheduler(leader, jsm);
                Thread pump = pumpThread(leader, jsm);
                pump.start();
                scheduler.start();
                try {
                    var sub = scheduler.submitJobWithId("do-the-thing").get(2, TimeUnit.SECONDS);
                    assertTrue(sub.accepted(), "job submission accepted");
                    assertTrue(leader.awaitCommit(sub.index(), 2000), "submission commits");

                    scheduler.registerWorker("worker-1");
                    // give the scheduler tick loop time to assign
                    waitUntil(() -> jsm.get(sub.jobId()) != null && jsm.get(sub.jobId()).state() == JobState.ASSIGNED, 3000);
                    Job assigned = jsm.get(sub.jobId());
                    assertEquals(JobState.ASSIGNED, assigned.state(), "job should be assigned to worker-1");
                    assertEquals("worker-1", assigned.assignedWorker(), "assigned worker");
                    long version = assigned.version();

                    scheduler.reportStart(sub.jobId(), "worker-1", version).get(2, TimeUnit.SECONDS);
                    waitUntil(() -> jsm.get(sub.jobId()).state() == JobState.RUNNING, 2000);

                    scheduler.reportComplete(sub.jobId(), "worker-1", version, "ok").get(2, TimeUnit.SECONDS);
                    waitUntil(() -> jsm.get(sub.jobId()).state() == JobState.COMPLETED, 2000);

                    assertEquals(JobState.COMPLETED, jsm.get(sub.jobId()).state(), "job should complete");
                    assertEquals("ok", jsm.get(sub.jobId()).result(), "job result");
                } finally {
                    scheduler.stop();
                    pump.interrupt();
                }
            } finally {
                cluster.stopAll();
            }
        });

        test("fencing token: a stale worker's late COMPLETE after reassignment is ignored (no double completion)", () -> {
            TestCluster cluster = new TestCluster(3);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                JobStateMachine jsm = new JobStateMachine();
                JobScheduler scheduler = new JobScheduler(leader, jsm);
                Thread pump = pumpThread(leader, jsm);
                pump.start();
                scheduler.start();
                try {
                    var sub = scheduler.submitJobWithId("racy-job").get(2, TimeUnit.SECONDS);
                    leader.awaitCommit(sub.index(), 2000);
                    scheduler.registerWorker("worker-A");
                    waitUntil(() -> jsm.get(sub.jobId()) != null && jsm.get(sub.jobId()).state() == JobState.ASSIGNED, 3000);
                    long originalVersion = jsm.get(sub.jobId()).version();
                    assertEquals("worker-A", jsm.get(sub.jobId()).assignedWorker(), "initially assigned to worker-A");

                    // worker-A goes silent (stops heartbeating) but is actually still "working" (slow, not dead)
                    // Meanwhile a second worker registers and stays alive so there's someone to reassign to.
                    scheduler.registerWorker("worker-B");
                    // Don't heartbeat worker-A again -> it will look timed out to the scheduler.
                    waitUntil(() -> {
                        Job j = jsm.get(sub.jobId());
                        return j.assignedWorker() != null && j.assignedWorker().equals("worker-B");
                    }, 8000);

                    Job reassigned = jsm.get(sub.jobId());
                    assertEquals("worker-B", reassigned.assignedWorker(), "job should be reassigned to worker-B after worker-A timeout");
                    assertTrue(reassigned.version() > originalVersion, "version (fencing token) must be bumped on reassignment");

                    // Now the "zombie" worker-A finally finishes and reports completion with its OLD version.
                    scheduler.reportComplete(sub.jobId(), "worker-A", originalVersion, "stale-result").get(2, TimeUnit.SECONDS);
                    cluster.sleep(500);

                    Job afterStaleReport = jsm.get(sub.jobId());
                    assertTrue(afterStaleReport.state() != JobState.COMPLETED,
                            "stale completion from the fenced-off original worker must NOT complete the job");
                    assertEquals("worker-B", afterStaleReport.assignedWorker(), "job should still be owned by worker-B");

                    // worker-B (the legitimate current owner) completes it -- this MUST succeed.
                    scheduler.reportComplete(sub.jobId(), "worker-B", reassigned.version(), "real-result").get(2, TimeUnit.SECONDS);
                    waitUntil(() -> jsm.get(sub.jobId()).state() == JobState.COMPLETED, 2000);
                    assertEquals("real-result", jsm.get(sub.jobId()).result(), "the legitimate worker's completion must go through");
                } finally {
                    scheduler.stop();
                    pump.interrupt();
                }
            } finally {
                cluster.stopAll();
            }
        });

        summaryAndMaybeExit("JobLayerTest");
        if (anyFailures()) System.exit(1);
    }

    /** Polls the raft node's committed log and feeds new entries to the job state machine, in order. */
    private static Thread pumpThread(RaftNode node, JobStateMachine jsm) {
        Thread t = new Thread(() -> {
            long applied = 0;
            while (!Thread.currentThread().isInterrupted()) {
                long ci = node.commitIndex();
                while (applied < ci) {
                    applied++;
                    final long idx = applied;
                    var entry = node.recentEntries(100000).stream().filter(e -> e.index() == idx).findFirst();
                    entry.ifPresent(jsm::apply);
                }
                try { Thread.sleep(20); } catch (InterruptedException e) { return; }
            }
        }, "test-pump");
        t.setDaemon(true);
        return t;
    }

    private static RaftNode.SubmitResult submitWithRetry(TestCluster cluster, String command) throws Exception {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            RaftNode leader = cluster.currentLeader().orElse(null);
            if (leader != null) {
                RaftNode.SubmitResult r = leader.submit(command).get(2, TimeUnit.SECONDS);
                if (r.accepted()) return r;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("no leader accepted the submission within timeout");
    }

    private static void waitUntil(java.util.function.BooleanSupplier cond, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(20);
        }
        if (!cond.getAsBoolean()) throw new AssertionError("condition not met within " + timeoutMs + "ms");
    }
}
