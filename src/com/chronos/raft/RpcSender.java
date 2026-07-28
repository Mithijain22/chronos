package com.chronos.raft;

import java.util.concurrent.CompletableFuture;

/**
 * How a RaftNode talks to its peers. Two implementations exist in this project:
 *  - InMemoryTransport (test package): in-process, used for fast, deterministic,
 *    repeated correctness tests (vote splitting, partitions) without real sockets.
 *  - HttpRpcTransport (com.chronos.transport): real HTTP calls between separate
 *    JVM processes, used for the actual multi-process demo/deployment.
 *
 * A failed/unreachable peer should complete the future exceptionally (or time out) --
 * RaftNode treats that the same as "no response yet", which is exactly how Raft is
 * supposed to tolerate a minority of unreachable nodes.
 */
public interface RpcSender {
    CompletableFuture<RequestVoteResponse> sendRequestVote(String peerId, RequestVoteRequest req);
    CompletableFuture<AppendEntriesResponse> sendAppendEntries(String peerId, AppendEntriesRequest req);
    CompletableFuture<InstallSnapshotResponse> sendInstallSnapshot(String peerId, InstallSnapshotRequest req);
}
