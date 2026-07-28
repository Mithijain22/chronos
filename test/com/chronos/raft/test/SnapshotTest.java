package com.chronos.raft.test;

import com.chronos.raft.RaftNode;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.chronos.raft.test.MiniTest.*;

/**
 * Log compaction / snapshotting tests. RaftNode compacts once a node has applied 10+
 * entries beyond its current snapshot base (see RaftNode.SNAPSHOT_THRESHOLD) -- these
 * tests submit enough entries to reliably cross that threshold and verify: (1) compaction
 * actually happens and trims the log while state is preserved, (2) a follower that was
 * down through multiple compactions can ONLY catch up via InstallSnapshot (replaying the
 * raw history is literally impossible once the leader has discarded it), and (3) a
 * restarted node correctly reloads its state from a persisted snapshot rather than losing it.
 */
public final class SnapshotTest {

    public static void main(String[] args) throws Exception {
        System.out.println("Log compaction / snapshotting tests");

        test("compaction triggers past the threshold and trims the log while state is preserved", () -> {
            TestCluster cluster = new TestCluster(3);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                List<String> commands = new ArrayList<>();
                for (int i = 0; i < 15; i++) {
                    String cmd = "cmd-" + i;
                    commands.add(cmd);
                    cluster.submitAndAwaitCommit(cmd, 8000);
                }
                cluster.sleep(500); // let followers apply + the leader's own compaction check run

                assertTrue(leader.snapshotBaseIndex() > 0,
                        "leader should have compacted at least once after 15 submissions past a threshold of 10");

                RecordingStateMachine leaderSm = cluster.stateMachines.get(leaderIdOf(cluster, leader));
                List<String> appliedCommands = leaderSm.applied.stream().map(e -> e.command()).collect(Collectors.toList());
                assertTrue(appliedCommands.containsAll(commands),
                        "all submitted commands should still be reflected in applied state even after compaction");
            } finally {
                cluster.stopAll();
            }
        });

        test("a follower down through multiple compactions catches up via InstallSnapshot (impossible any other way)", () -> {
            TestCluster cluster = new TestCluster(3);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                String victim = cluster.nodes.keySet().stream().filter(id -> !id.equals(leaderIdOf(cluster, leader))).findFirst().orElseThrow();

                cluster.network.killNode(victim);

                // Submit enough entries that the leader compacts more than once while the
                // follower is down -- by the time it revives, the leader no longer HAS the
                // raw entries this follower would need; the only way it can possibly catch
                // up is via InstallSnapshot.
                List<String> commands = new ArrayList<>();
                for (int i = 0; i < 25; i++) {
                    String cmd = "victim-test-" + i;
                    commands.add(cmd);
                    cluster.submitAndAwaitCommit(cmd, 8000);
                }
                cluster.sleep(500);
                long leaderBaseBeforeRevive = leader.snapshotBaseIndex();
                assertTrue(leaderBaseBeforeRevive >= 10,
                        "leader should have compacted well past the entries the down follower is missing");

                cluster.network.reviveNode(victim);
                cluster.sleep(3000); // allow InstallSnapshot + any remaining AppendEntries catch-up to run

                RaftNode victimNode = cluster.nodes.get(victim);
                assertTrue(victimNode.snapshotBaseIndex() > 0,
                        "revived follower must have installed a snapshot (it could not possibly have replayed the compacted-away history)");
                assertEquals(leader.lastLogIndex(), victimNode.lastLogIndex(),
                        "revived follower's log length must match the leader's after catch-up");
                assertEquals(leader.commitIndex(), victimNode.commitIndex(),
                        "revived follower's commit index must match the leader's after catch-up");

                RecordingStateMachine victimSm = cluster.stateMachines.get(victim);
                List<String> victimCommands = victimSm.applied.stream().map(e -> e.command()).collect(Collectors.toList());
                assertTrue(victimCommands.containsAll(commands),
                        "revived follower's state must reflect every command, including ones from before it went down");
            } finally {
                cluster.stopAll();
            }
        });

        test("a node restarted after compacting reloads its state correctly from the persisted snapshot", () -> {
            TestCluster cluster = new TestCluster(3);
            cluster.startAll();
            try {
                RaftNode leader = cluster.awaitSingleLeader(3000).orElseThrow();
                List<String> commands = new ArrayList<>();
                for (int i = 0; i < 15; i++) {
                    String cmd = "restart-test-" + i;
                    commands.add(cmd);
                    cluster.submitAndAwaitCommit(cmd, 8000);
                }
                cluster.sleep(500);

                String victim = cluster.nodes.keySet().stream().filter(id -> !id.equals(leaderIdOf(cluster, leader))).findFirst().orElseThrow();
                RaftNode victimNode = cluster.nodes.get(victim);
                assertTrue(victimNode.snapshotBaseIndex() > 0, "the node we're about to restart should have compacted at least once");
                long baseBeforeRestart = victimNode.snapshotBaseIndex();

                cluster.restartNode(victim); // simulates a real process crash + restart
                cluster.sleep(1500);

                RaftNode restarted = cluster.nodes.get(victim);
                assertTrue(restarted.snapshotBaseIndex() >= baseBeforeRestart,
                        "restarted node must reload its snapshot base from disk, not start over from zero");

                RecordingStateMachine restartedSm = cluster.stateMachines.get(victim);
                List<String> restartedCommands = restartedSm.applied.stream().map(e -> e.command()).collect(Collectors.toList());
                assertTrue(restartedCommands.containsAll(commands),
                        "restarted node's state (recovered from its persisted snapshot) must still reflect all previously-applied commands");
            } finally {
                cluster.stopAll();
            }
        });

        summaryAndMaybeExit("SnapshotTest");
        if (anyFailures()) System.exit(1);
    }

    private static String leaderIdOf(TestCluster cluster, RaftNode leader) {
        return leader.id();
    }
}
