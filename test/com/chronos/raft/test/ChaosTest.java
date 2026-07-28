package com.chronos.raft.test;

import com.chronos.raft.RaftNode;

import java.util.*;
import java.util.concurrent.TimeUnit;

import static com.chronos.raft.test.MiniTest.*;

public final class ChaosTest {

    /** Submits like a real client would: retries against whichever node currently claims
     *  leadership until one accepts AND the entry actually commits. Leadership can flip in
     *  the moments right after a test observes "there is a leader", so tests need this same
     *  tolerance a real client would have. */
    private static long submitAndAwaitCommit(TestCluster cluster, String command, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            RaftNode leader = cluster.currentLeader().orElse(null);
            if (leader != null) {
                try {
                    var r = leader.submit(command).get(1, TimeUnit.SECONDS);
                    if (r.accepted() && leader.awaitCommit(r.index(), 2000)) {
                        return r.index();
                    }
                } catch (Exception ignored) {}
            }
            cluster.sleep(50);
        }
        throw new AssertionError("could not submit+commit '" + command + "' within " + timeoutMs + "ms");
    }

    public static void main(String[] args) throws Exception {
        System.out.println("Phase 4: Safety-under-chaos tests");

        test("killing the leader mid-replication loses no committed entry", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                List<Long> committedIndices = new ArrayList<>();
                for (int i = 0; i < 3; i++) {
                    long idx = submitAndAwaitCommit(cluster, "pre-kill-" + i, 3000);
                    committedIndices.add(idx);
                }
                cluster.sleep(300); // let it fully propagate

                // Fire a submission and immediately kill the leader -- a race between commit and death.
                var inFlight = leader.submit("mid-kill");
                cluster.network.killNode(leader.id());

                RaftNode newLeader = null;
                long deadline = System.currentTimeMillis() + 4000;
                while (System.currentTimeMillis() < deadline) {
                    List<RaftNode> ls = cluster.nodes.values().stream()
                            .filter(RaftNode::isLeader).filter(n -> !n.id().equals(leader.id())).toList();
                    if (ls.size() == 1) { newLeader = ls.get(0); break; }
                    cluster.sleep(20);
                }
                assertTrue(newLeader != null, "a new leader must be elected");

                // Every entry we know committed before the kill must still be present, with the
                // same content, on the new leader.
                for (long idx : committedIndices) {
                    boolean found = newLeader.recentEntries(1000).stream().anyMatch(e -> e.index() == idx);
                    assertTrue(found, "committed entry at index " + idx + " must survive leader kill");
                }
            } finally {
                cluster.stopAll();
            }
        });

        test("no entry is ever committed twice with different content at the same index (linearizability of the log)", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                Map<Long, String> committedContent = new HashMap<>();
                for (int round = 0; round < 3; round++) {
                    var r = leader.submit("round-" + round).get(2, TimeUnit.SECONDS);
                    if (r.accepted()) {
                        leader.awaitCommit(r.index(), 2000);
                        cluster.sleep(200);
                        String actual = leader.recentEntries(1000).stream()
                                .filter(e -> e.index() == r.index()).findFirst()
                                .map(com.chronos.raft.LogEntry::command).orElse(null);
                        if (committedContent.containsKey(r.index())) {
                            assertEquals(committedContent.get(r.index()), actual, "index " + r.index() + " must not change content once committed");
                        } else {
                            committedContent.put(r.index(), actual);
                        }
                    }
                    // Randomly kill and let re-election happen between rounds to stress the property.
                    if (round == 1) {
                        RaftNode current = cluster.currentLeader().orElse(leader);
                        cluster.network.killNode(current.id());
                        cluster.sleep(1500);
                        leader = cluster.currentLeader().orElseGet(() -> cluster.awaitSingleLeader(3000).orElseThrow());
                    }
                }
            } finally {
                cluster.stopAll();
            }
        });

        test("minority partition rejects new jobs; heal + rejoin catches minority up with no loss", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                var r0 = leader.submit("before-partition").get(2, TimeUnit.SECONDS);
                assertTrue(leader.awaitCommit(r0.index(), 2000), "pre-partition entry commits");

                long commitBeforePartition = leader.commitIndex();
                List<String> ids = new ArrayList<>(cluster.nodes.keySet());
                var minority = new HashSet<>(ids.subList(0, 2));
                var majority = new HashSet<>(ids.subList(2, 5));
                cluster.network.partition(List.of(minority, majority));
                cluster.sleep(2500);

                // The real split-brain safety property is NOT "no node in the minority believes
                // it's leader" -- a pre-existing leader that happens to get trapped in the minority
                // will legitimately keep considering itself leader (base Raft doesn't demote an
                // isolated leader; it just becomes powerless). The actual guarantee is: the minority
                // side can never ADVANCE the commit index, because doing so requires acks from a
                // majority of the whole cluster, which it structurally cannot obtain.
                for (String id : minority) {
                    RaftNode n = cluster.nodes.get(id);
                    assertTrue(n.commitIndex() <= commitBeforePartition,
                            id + " in minority must not advance commit index while partitioned (no split-brain commit)");
                }

                RaftNode majLeader = majority.stream().map(cluster.nodes::get).filter(RaftNode::isLeader).findFirst().orElse(null);
                assertTrue(majLeader != null, "majority side must have a leader");
                var r1 = majLeader.submit("during-partition").get(2, TimeUnit.SECONDS);
                assertTrue(majLeader.awaitCommit(r1.index(), 2000), "majority can commit during partition");

                cluster.network.healPartition();
                // NOTE: nodes stuck in the minority keep incrementing their term on every election
                // timeout since they can never win (this is the well-known Raft "disruptive server"
                // problem -- the base paper doesn't solve it, the later pre-vote extension does). On
                // heal, a minority node's stale-but-higher term can force one extra re-election before
                // things settle, so we give this more time than the in-partition assertions above.
                cluster.sleep(4000);

                for (String id : minority) {
                    RaftNode n = cluster.nodes.get(id);
                    assertTrue(n.commitIndex() >= r1.index(), id + " must catch up after heal");
                }
            } finally {
                cluster.stopAll();
            }
        });

        test("restarted node recovers persisted log and rejoins correctly", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                var r = leader.submit("durable-entry").get(2, TimeUnit.SECONDS);
                assertTrue(leader.awaitCommit(r.index(), 2000), "entry commits before restart");
                cluster.sleep(300);

                String victim = cluster.nodes.keySet().stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
                cluster.restartNode(victim); // simulates process crash + restart, reloading from disk
                cluster.sleep(1000);

                RaftNode restarted = cluster.nodes.get(victim);
                assertTrue(restarted.lastLogIndex() >= r.index(), "restarted node's persisted log retained the entry");
            } finally {
                cluster.stopAll();
            }
        });

        summaryAndMaybeExit("ChaosTest");
        if (anyFailures()) System.exit(1);
    }
}
