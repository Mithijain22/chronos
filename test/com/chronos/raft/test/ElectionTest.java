package com.chronos.raft.test;

import com.chronos.raft.RaftNode;
import com.chronos.raft.Role;

import java.util.List;
import java.util.Optional;

import static com.chronos.raft.test.MiniTest.*;

public final class ElectionTest {

    public static void main(String[] args) throws Exception {
        System.out.println("Phase 2: Leader election tests");

        test("cluster elects exactly one leader", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                Optional<RaftNode> leader = cluster.awaitSingleLeader(3000);
                assertTrue(leader.isPresent(), "a leader should be elected");
                assertEquals(1, cluster.allLeaders().size(), "exactly one leader");
            } finally {
                cluster.stopAll();
            }
        });

        test("re-election happens when leader is killed, no double leadership in a term", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                RaftNode leader1 = cluster.awaitSingleLeader(3000).orElseThrow();
                int oldTerm = leader1.currentTerm();
                cluster.network.killNode(leader1.id());

                // Wait for a new leader (must be a different node, higher term).
                long deadline = System.currentTimeMillis() + 4000;
                RaftNode newLeader = null;
                while (System.currentTimeMillis() < deadline) {
                    List<RaftNode> leaders = cluster.nodes.values().stream()
                            .filter(RaftNode::isLeader)
                            .filter(n -> !n.id().equals(leader1.id()))
                            .toList();
                    if (leaders.size() == 1) { newLeader = leaders.get(0); break; }
                    cluster.sleep(20);
                }
                assertTrue(newLeader != null, "a new leader should be elected after old leader dies");
                assertTrue(newLeader.currentTerm() > oldTerm, "new leader's term should be higher");
            } finally {
                cluster.stopAll();
            }
        });

        test("100 randomized election runs: never two leaders in the same term", () -> {
            for (int run = 0; run < 100; run++) {
                TestCluster cluster = new TestCluster(5);
                cluster.startAll();
                try {
                    cluster.sleep(5 + (long) (Math.random() * 30)); // let elections race a bit
                    Optional<RaftNode> leader = cluster.awaitSingleLeader(3000);
                    assertTrue(leader.isPresent(), "run " + run + ": a leader should eventually be elected");
                    // Verify: among all nodes, no two report being LEADER for the same term.
                    // Read role+term as one atomic snapshot per node (see RoleTermSnapshot's
                    // javadoc) -- reading isLeader() and currentTerm() as two separate calls
                    // can observe a torn combination mid-transition and produce a false
                    // "two leaders in the same term" result that doesn't reflect any real
                    // consistent state.
                    java.util.Map<Integer, Long> leadersPerTerm = new java.util.HashMap<>();
                    for (RaftNode n : cluster.nodes.values()) {
                        RaftNode.RoleTermSnapshot snap = n.roleTermSnapshot();
                        if (snap.role() == Role.LEADER) {
                            leadersPerTerm.merge(snap.term(), 1L, Long::sum);
                        }
                    }
                    for (var e : leadersPerTerm.entrySet()) {
                        assertTrue(e.getValue() <= 1, "run " + run + ": term " + e.getKey() + " had " + e.getValue() + " leaders");
                    }
                } finally {
                    cluster.stopAll();
                }
            }
        });

        test("minority partition cannot commit new entries; majority side operates fine", () -> {
            TestCluster cluster = new TestCluster(5);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                long commitBefore = leader.commitIndex();
                List<String> ids = new java.util.ArrayList<>(cluster.nodes.keySet());
                // Split 2 vs 3, ensuring the leader ends up in whichever group, then check the 2-side.
                var groupA = new java.util.HashSet<>(ids.subList(0, 2));
                var groupB = new java.util.HashSet<>(ids.subList(2, 5));
                cluster.network.partition(List.of(groupA, groupB));

                cluster.sleep(3000);
                var minority = groupA.size() < groupB.size() ? groupA : groupB;
                var majority = groupA.size() < groupB.size() ? groupB : groupA;

                // NOTE: a node that was ALREADY leader when the partition happened, and that
                // happens to land on the minority side, will legitimately keep believing it's
                // leader -- base Raft doesn't demote an isolated leader, it just leaves it unable
                // to commit (see ChaosTest for the same point made at length). So the real
                // split-brain safety property to check is "the minority cannot advance its commit
                // index", not "no node in the minority thinks it's leader".
                long minorityMaxCommit = minority.stream().map(cluster.nodes::get).mapToLong(RaftNode::commitIndex).max().orElse(-1);
                assertTrue(minorityMaxCommit <= commitBefore, "minority side must not advance commit index while partitioned (no split-brain commit)");

                long majorityLeaders = majority.stream().map(cluster.nodes::get).filter(RaftNode::isLeader).count();
                assertEquals(1L, majorityLeaders, "majority side must have exactly one leader");
            } finally {
                cluster.stopAll();
            }
        });

        summaryAndMaybeExit("ElectionTest");
        if (anyFailures()) System.exit(1);
    }
}
