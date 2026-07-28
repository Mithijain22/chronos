package com.chronos.raft.test;

import com.chronos.raft.RaftNode;

import static com.chronos.raft.test.MiniTest.*;

public final class ReplicationTest {

    public static void main(String[] args) throws Exception {
        System.out.println("Phase 3: Log replication tests");

        test("committed entries replicate to all followers", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                long idx = cluster.submitAndAwaitCommit("hello", 8000);

                cluster.sleep(500); // let followers catch up on the heartbeat
                for (RaftNode n : cluster.nodes.values()) {
                    assertTrue(n.commitIndex() >= idx, n.id() + " should have caught up commitIndex");
                }
            } finally {
                cluster.stopAll();
            }
        });

        test("a follower that misses entries while down catches up correctly on rejoin", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                String victim = cluster.nodes.keySet().stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();

                cluster.network.killNode(victim);
                for (int i = 0; i < 5; i++) {
                    cluster.submitAndAwaitCommit("entry-" + i, 8000);
                }
                long committedBeforeRejoin = leader.commitIndex();

                cluster.network.reviveNode(victim);
                cluster.sleep(1000); // allow AppendEntries backfill to run

                RaftNode victimNode = cluster.nodes.get(victim);
                assertTrue(victimNode.commitIndex() >= committedBeforeRejoin,
                        "revived follower should catch up to leader's commit index");
                assertEquals(leader.lastLogIndex(), victimNode.lastLogIndex(), "revived follower's log should match leader's");
            } finally {
                cluster.stopAll();
            }
        });

        test("stale leader's uncommitted conflicting entries get overwritten by new leader", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                RaftNode leader1 = cluster.awaitSingleLeader(3000).orElseThrow();
                cluster.submitAndAwaitCommit("base", 8000);
                cluster.sleep(300);

                var solo = new java.util.HashSet<String>(java.util.List.of(leader1.id()));
                var rest = new java.util.HashSet<>(cluster.nodes.keySet());
                rest.remove(leader1.id());
                cluster.network.partition(java.util.List.of(solo, rest));

                leader1.submit("orphaned-uncommitted").get(5, java.util.concurrent.TimeUnit.SECONDS);
                cluster.sleep(300);
                assertTrue(leader1.commitIndex() < leader1.lastLogIndex(),
                        "orphaned entry must remain uncommitted on the isolated old leader");

                cluster.sleep(2000);
                RaftNode newLeader = rest.stream().map(cluster.nodes::get).filter(RaftNode::isLeader).findFirst().orElse(null);
                assertTrue(newLeader != null, "majority side should elect a new leader");
                var r1 = newLeader.submit("real-entry").get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertTrue(newLeader.awaitCommit(r1.index(), 5000), "new leader's entry should commit");

                cluster.network.healPartition();
                cluster.sleep(1500);

                assertEquals("real-entry", commandAt(cluster, leader1.id(), r1.index()),
                        "old leader's log at that index must now match the new leader's committed entry");
            } finally {
                cluster.stopAll();
            }
        });

        summaryAndMaybeExit("ReplicationTest");
        if (anyFailures()) System.exit(1);
    }

    private static String commandAt(TestCluster cluster, String nodeId, long index) {
        return cluster.nodes.get(nodeId).recentEntries(1000).stream()
                .filter(e -> e.index() == index)
                .findFirst()
                .map(com.chronos.raft.LogEntry::command)
                .orElse(null);
    }
}
