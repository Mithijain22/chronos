package com.chronos.raft.test;

import com.chronos.raft.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

public final class TestCluster {
    public final InMemoryNetwork network = new InMemoryNetwork();
    public final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    public final Map<String, RecordingStateMachine> stateMachines = new LinkedHashMap<>();
    public final Map<String, Path> dataDirs = new LinkedHashMap<>();

    public TestCluster(int nodeCount) {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < nodeCount; i++) ids.add("node" + i);
        for (String id : ids) {
            List<String> peers = new ArrayList<>(ids);
            peers.remove(id);
            try {
                Path dir = Files.createTempDirectory("chronos-test-" + id);
                dataDirs.put(id, dir);
                RecordingStateMachine sm = new RecordingStateMachine();
                stateMachines.put(id, sm);
                RaftNode node = new RaftNode(id, peers, dir, network.senderFor(id), sm);
                nodes.put(id, node);
                network.register(id, node);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    /** Re-create a node from its existing (on-disk) state, simulating a process restart. */
    public void restartNode(String id) {
        RaftNode old = nodes.get(id);
        if (old != null) old.stop();
        List<String> peers = new ArrayList<>(nodes.keySet());
        peers.remove(id);
        RecordingStateMachine sm = stateMachines.get(id); // keep applied history for inspection is fine either way
        RaftNode node = new RaftNode(id, peers, dataDirs.get(id), network.senderFor(id), sm);
        nodes.put(id, node);
        network.register(id, node);
        node.start();
    }

    public void startAll() {
        for (RaftNode n : nodes.values()) n.start();
    }

    public void stopAll() {
        for (RaftNode n : nodes.values()) n.stop();
        network.shutdown();
    }

    public Optional<RaftNode> currentLeader() {
        return nodes.values().stream().filter(RaftNode::isLeader).findFirst();
    }

    public List<RaftNode> allLeaders() {
        return nodes.values().stream().filter(RaftNode::isLeader).toList();
    }

    public void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    /** Polls until exactly one leader exists (or times out), returning it. */
    public Optional<RaftNode> awaitSingleLeader(long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            List<RaftNode> leaders = allLeaders();
            if (leaders.size() == 1) return Optional.of(leaders.get(0));
            sleep(20);
        }
        return Optional.empty();
    }

    /**
     * Submits like a real client would: retries against whichever node currently claims
     * leadership until one both accepts AND the entry actually commits, within an overall
     * deadline. This matters for two reasons beyond just "leadership can flip between
     * observing a leader and submitting to it": (1) PersistentLog fsyncs synchronously on
     * every append/AppendEntries, and disk write latency varies a lot across machines/OSes
     * (e.g. measured meaningfully slower on Windows with real-time antivirus scanning than
     * on a fast Linux SSD this was developed against), so a single fixed short timeout can
     * be a false negative on a genuinely-correct, just-slower system; and (2) it mirrors how
     * a real client is expected to behave against a Raft cluster anyway.
     */
    public long submitAndAwaitCommit(String command, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        Exception last = null;
        while (System.currentTimeMillis() < deadline) {
            RaftNode leader = currentLeader().orElse(null);
            if (leader != null) {
                try {
                    long remaining = Math.max(500, deadline - System.currentTimeMillis());
                    var r = leader.submit(command).get(Math.min(remaining, 3000), java.util.concurrent.TimeUnit.MILLISECONDS);
                    if (r.accepted() && leader.awaitCommit(r.index(), Math.min(remaining, 5000))) {
                        return r.index();
                    }
                } catch (Exception e) {
                    last = e;
                }
            }
            sleep(50);
        }
        throw new AssertionError("could not submit+commit '" + command + "' within " + timeoutMs + "ms"
                + (last != null ? " (last error: " + last + ")" : ""));
    }
}
