package com.chronos.raft.test;

import com.chronos.raft.*;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * A tiny in-process "network" used only by tests. Lets us simulate dropped RPCs and
 * network partitions between named nodes without spinning up real sockets, so the
 * chaos/election tests in this package can run hundreds of iterations quickly and
 * deterministically-enough to catch rare timing bugs (per the build plan's Phase 2
 * requirement to run the election test 100+ times with randomized timing).
 */
public final class InMemoryNetwork {

    private final Map<String, RpcSender> senders = new ConcurrentHashMap<>();
    private final Map<String, RaftNode> nodes = new ConcurrentHashMap<>();
    private final Set<String> unreachable = ConcurrentHashMap.newKeySet(); // globally "dead" nodes
    private final Map<String, Set<String>> partitionGroups = new ConcurrentHashMap<>(); // nodeId -> reachable peer set (null = all)
    private final ScheduledExecutorService netExec = Executors.newScheduledThreadPool(4);

    public void register(String nodeId, RaftNode node) {
        nodes.put(nodeId, node);
    }

    public RpcSender senderFor(String fromNodeId) {
        return senders.computeIfAbsent(fromNodeId, id -> new RpcSender() {
            @Override
            public CompletableFuture<RequestVoteResponse> sendRequestVote(String peerId, RequestVoteRequest req) {
                return deliver(id, peerId, () -> nodes.get(peerId).handleRequestVote(req));
            }
            @Override
            public CompletableFuture<AppendEntriesResponse> sendAppendEntries(String peerId, AppendEntriesRequest req) {
                return deliver(id, peerId, () -> nodes.get(peerId).handleAppendEntries(req));
            }
            @Override
            public CompletableFuture<InstallSnapshotResponse> sendInstallSnapshot(String peerId, InstallSnapshotRequest req) {
                return deliver(id, peerId, () -> nodes.get(peerId).handleInstallSnapshot(req));
            }
        });
    }

    private <T> CompletableFuture<T> deliver(String from, String to, java.util.function.Supplier<CompletableFuture<T>> call) {
        CompletableFuture<T> result = new CompletableFuture<>();
        if (unreachable.contains(from) || unreachable.contains(to) || !canReach(from, to) || !nodes.containsKey(to)) {
            netExec.schedule(() -> result.completeExceptionally(new RuntimeException("unreachable")), 1, TimeUnit.MILLISECONDS);
            return result;
        }
        // small simulated network delay
        netExec.schedule(() -> {
            try {
                call.get().whenComplete((v, err) -> {
                    if (err != null) result.completeExceptionally(err);
                    else result.complete(v);
                });
            } catch (Exception e) {
                result.completeExceptionally(e);
            }
        }, 1 + (long) (Math.random() * 5), TimeUnit.MILLISECONDS);
        return result;
    }

    private boolean canReach(String from, String to) {
        Set<String> group = partitionGroups.get(from);
        return group == null || group.contains(to);
    }

    /** Kills a node's connectivity entirely (simulates process kill from the network's point of view). */
    public void killNode(String nodeId) { unreachable.add(nodeId); }
    public void reviveNode(String nodeId) { unreachable.remove(nodeId); }

    /** Splits the network into partitions; each group can only reach nodes within its own group. */
    public void partition(List<Set<String>> groups) {
        for (Set<String> g : groups) {
            for (String n : g) partitionGroups.put(n, g);
        }
    }

    public void healPartition() { partitionGroups.clear(); }

    public void shutdown() { netExec.shutdownNow(); }
}
