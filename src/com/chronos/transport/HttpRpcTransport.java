package com.chronos.transport;

import com.chronos.raft.*;
import com.chronos.util.Json;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Real inter-node transport: RequestVote/AppendEntries travel as JSON over HTTP POST
 * to a peer's address. This is what makes the "multi-process" claim honest -- each
 * RaftNode in the real deployment runs in its own JVM process and only talks to peers
 * through this class, over real sockets.
 *
 * Timeouts here are deliberately short and well under the election timeout (500-1000ms)
 * so that a genuinely dead/unreachable peer fails fast rather than tying up the leader's
 * replication loop.
 */
public final class HttpRpcTransport implements RpcSender {

    // NOTE: this needs to comfortably exceed how long a receiving node's fsync-before-reply can
    // take (see PersistentLog.appendLine -- AppendEntries handling does a synchronous fsync before
    // responding, which is what makes the durability guarantee real). 250ms was fine on the fast
    // local SSD this was originally developed against, but was measured to be too tight on Windows
    // with real-time antivirus scanning the project's data directory, which can push a single fsync
    // well past 250ms and made genuinely-alive-but-slow followers look unreachable. This value only
    // affects how quickly a truly dead peer is *noticed* (replication itself is async/non-blocking),
    // so being generous here costs responsiveness-to-failure, not correctness.
    private static final Duration RPC_TIMEOUT = Duration.ofMillis(2000);

    // InstallSnapshot is rare (only sent when a follower has fallen behind the leader's
    // compacted log base) but does more work per call than a normal AppendEntries: the
    // receiver replaces its entire state machine state and rewrites its log file. Give it
    // more headroom than the routine heartbeat/replication timeout above.
    private static final Duration SNAPSHOT_RPC_TIMEOUT = Duration.ofMillis(5000);

    private final Map<String, String> peerAddresses; // peerId -> "http://host:port"
    private final HttpClient client;

    public HttpRpcTransport(Map<String, String> peerAddresses) {
        this.peerAddresses = peerAddresses;
        this.client = HttpClient.newBuilder()
                .connectTimeout(RPC_TIMEOUT)
                .build();
    }

    @Override
    public CompletableFuture<RequestVoteResponse> sendRequestVote(String peerId, RequestVoteRequest req) {
        return post(peerId, "/raft/requestVote", Json.write(req.toMap()), RPC_TIMEOUT)
                .thenApply(body -> RequestVoteResponse.fromMap(Json.parseObject(body)));
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> sendAppendEntries(String peerId, AppendEntriesRequest req) {
        return post(peerId, "/raft/appendEntries", Json.write(req.toMap()), RPC_TIMEOUT)
                .thenApply(body -> AppendEntriesResponse.fromMap(Json.parseObject(body)));
    }

    @Override
    public CompletableFuture<InstallSnapshotResponse> sendInstallSnapshot(String peerId, InstallSnapshotRequest req) {
        return post(peerId, "/raft/installSnapshot", Json.write(req.toMap()), SNAPSHOT_RPC_TIMEOUT)
                .thenApply(body -> InstallSnapshotResponse.fromMap(Json.parseObject(body)));
    }

    private CompletableFuture<String> post(String peerId, String path, String jsonBody, Duration timeout) {
        String base = peerAddresses.get(peerId);
        if (base == null) {
            CompletableFuture<String> f = new CompletableFuture<>();
            f.completeExceptionally(new IllegalArgumentException("Unknown peer: " + peerId));
            return f;
        }
        HttpRequest request;
        try {
            request = HttpRequest.newBuilder()
                    .uri(URI.create(base + path))
                    .timeout(timeout)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8))
                    .build();
        } catch (Exception e) {
            CompletableFuture<String> f = new CompletableFuture<>();
            f.completeExceptionally(e);
            return f;
        }
        return client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .thenApply(HttpResponse::body);
    }
}
