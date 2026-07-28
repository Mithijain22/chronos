package com.chronos.raft;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * A single Raft node implementing leader election, log replication, and the safety
 * rules from Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm"
 * (2014), Figure 2. This class has zero knowledge of "jobs" -- callers supply opaque
 * command strings and a StateMachine to apply committed entries to.
 *
 * Threading model: all state mutation happens on a single-threaded executor (raftExecutor)
 * so we never need fine-grained locking to reason about Raft's own invariants. RPC handlers
 * and timers are all submitted to that executor. Only PersistentLog/PersistentMeta (which
 * are individually thread-safe) may be touched off that thread for reads.
 */
public final class RaftNode {

    private static final int MIN_ELECTION_TIMEOUT_MS = 500;
    private static final int MAX_ELECTION_TIMEOUT_MS = 1000;
    private static final int HEARTBEAT_INTERVAL_MS = 100;

    // How many entries beyond the current snapshot base a node lets its log grow before
    // folding them into a fresh snapshot and discarding the raw entries. Kept small here
    // (vs. what a production Raft deployment might use) so compaction and the
    // InstallSnapshot path actually get exercised by normal test/demo usage rather than
    // requiring an unrealistic amount of traffic to ever trigger.
    private static final int SNAPSHOT_THRESHOLD = 10;

    private final String id;
    private final List<String> peerIds; // does not include self
    private final PersistentLog log;
    private final PersistentMeta meta;
    private final PersistentSnapshot snapshotStore;
    private final RpcSender rpc;
    private final StateMachine stateMachine;
    private final ScheduledExecutorService scheduler;
    private final ExecutorService raftExecutor;

    private volatile Role role = Role.FOLLOWER;
    private volatile String currentLeaderId = null;
    private volatile long commitIndex = 0;
    private volatile long lastApplied = 0;

    private final Map<String, Long> nextIndex = new ConcurrentHashMap<>();
    private final Map<String, Long> matchIndex = new ConcurrentHashMap<>();

    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;
    private final Random random = new Random();
    private final AtomicBoolean started = new AtomicBoolean(false);

    // Set of peer ids currently "partitioned away" from this node (app-level network
    // simulation used for the chaos demo -- see README limitations section).
    private final Set<String> blockedPeers = ConcurrentHashMap.newKeySet();

    private final List<Consumer<RaftEvent>> eventListeners = new CopyOnWriteArrayList<>();

    public RaftNode(String id, List<String> peerIds, Path dataDir, RpcSender rpc, StateMachine stateMachine) {
        this.id = id;
        this.peerIds = List.copyOf(peerIds);
        this.log = new PersistentLog(dataDir);
        this.meta = new PersistentMeta(dataDir);
        this.snapshotStore = new PersistentSnapshot(dataDir);
        this.rpc = rpc;
        this.stateMachine = stateMachine;
        this.scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "raft-timer-" + id);
            t.setDaemon(true);
            return t;
        });
        this.raftExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "raft-core-" + id);
            t.setDaemon(true);
            return t;
        });
    }

    // ------------------------------------------------------------------
    // Lifecycle
    // ------------------------------------------------------------------

    public void start() {
        if (!started.compareAndSet(false, true)) return;
        // If a snapshot exists (this node has compacted before), restore the state machine
        // from it and treat its lastIncludedIndex as a floor for both lastApplied and
        // commitIndex -- whatever was snapshotted was, by construction, already committed
        // and applied. Anything in the log beyond that (which PersistentLog already knows
        // not to include below its own base) gets applied normally once we learn the
        // current commitIndex from the next AppendEntries, same as before this feature existed.
        snapshotStore.load().ifPresent(snap -> {
            stateMachine.restoreFromSnapshot(snap.stateData());
            lastApplied = snap.lastIncludedIndex();
            if (commitIndex < snap.lastIncludedIndex()) commitIndex = snap.lastIncludedIndex();
        });
        emit(new RaftEvent(id, role, meta.currentTerm(), currentLeaderId, log.lastIndex(), commitIndex));
        resetElectionTimer();
    }

    public void stop() {
        scheduler.shutdownNow();
        raftExecutor.shutdownNow();
    }

    public void addEventListener(Consumer<RaftEvent> l) { eventListeners.add(l); }

    private void emit(RaftEvent e) { for (var l : eventListeners) l.accept(e); }

    // ------------------------------------------------------------------
    // Chaos control (application-level partition simulation)
    // ------------------------------------------------------------------

    public void setBlockedPeers(Set<String> peers) {
        blockedPeers.clear();
        blockedPeers.addAll(peers);
    }

    public Set<String> getBlockedPeers() { return Set.copyOf(blockedPeers); }

    // ------------------------------------------------------------------
    // Public read accessors (safe to call from any thread; volatile/concurrent fields)
    // ------------------------------------------------------------------

    public String id() { return id; }
    public Role role() { return role; }
    public int currentTerm() { return meta.currentTerm(); }
    public String currentLeaderId() { return currentLeaderId; }
    public long commitIndex() { return commitIndex; }
    public long lastLogIndex() { return log.lastIndex(); }
    public boolean isLeader() { return role == Role.LEADER; }
    public List<LogEntry> recentEntries(int n) {
        long from = Math.max(1, log.lastIndex() - n + 1);
        return log.entriesFrom(from);
    }
    public long lastApplied() { return lastApplied; }
    public long snapshotBaseIndex() { return log.baseIndex(); }

    /**
     * (role, term) captured atomically with respect to this node's own single-threaded
     * event loop -- i.e. no state transition (like stepDown, which changes both role and
     * term) can happen between reading the two. Plain isLeader() + currentTerm() as two
     * separate calls is NOT safe for cross-node invariant checks (e.g. "is any node
     * currently LEADER in term T"): role is a volatile field but currentTerm() reads
     * through a separately-locked PersistentMeta, so a caller doing two unsynchronized
     * reads back-to-back can observe a torn combination mid-transition (e.g. "still
     * reports LEADER" from just before a stepDown, paired with "already reports the new,
     * higher term" from just after it) that never existed as an actual consistent state.
     * This surfaced as an apparent (but false) "two leaders in the same term" test failure
     * before this method existed -- the fix belongs in how state is *observed*, not in
     * RaftNode's actual election logic, which was already correct.
     */
    public record RoleTermSnapshot(Role role, int term) {}

    public RoleTermSnapshot roleTermSnapshot() {
        try {
            return raftExecutor.submit(() -> new RoleTermSnapshot(role, meta.currentTerm())).get();
        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    // ------------------------------------------------------------------
    // Client-facing: submit a command. Returns the assigned (index, term) if this node
    // is currently the leader, or empty + the known leader id if not.
    // ------------------------------------------------------------------

    public record SubmitResult(boolean accepted, long index, int term, String leaderHint) {}

    public CompletableFuture<SubmitResult> submit(String command) {
        CompletableFuture<SubmitResult> result = new CompletableFuture<>();
        raftExecutor.submit(() -> {
            if (role != Role.LEADER) {
                result.complete(new SubmitResult(false, -1, meta.currentTerm(), currentLeaderId));
                return;
            }
            long index = log.append(meta.currentTerm(), command);
            nextIndex.put(id, index + 1);
            matchIndex.put(id, index);
            result.complete(new SubmitResult(true, index, meta.currentTerm(), id));
            replicateToAll();
        });
        return result;
    }

    /** Blocks (with timeout) until the entry at `index` is committed, for tests/demo convenience. */
    public boolean awaitCommit(long index, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (commitIndex >= index) return true;
            Thread.sleep(10);
        }
        return commitIndex >= index;
    }

    // ------------------------------------------------------------------
    // RequestVote RPC (Figure 2)
    // ------------------------------------------------------------------

    public CompletableFuture<RequestVoteResponse> handleRequestVote(RequestVoteRequest req) {
        CompletableFuture<RequestVoteResponse> result = new CompletableFuture<>();
        raftExecutor.submit(() -> {
            if (blockedPeers.contains(req.candidateId())) {
                // simulate a dropped/unreachable RPC under partition
                result.completeExceptionally(new RuntimeException("partitioned"));
                return;
            }
            int myTerm = meta.currentTerm();

            if (req.term() < myTerm) {
                result.complete(new RequestVoteResponse(myTerm, false));
                return;
            }
            if (req.term() > myTerm) {
                stepDown(req.term());
            }

            boolean logOk = isLogUpToDate(req.lastLogTerm(), req.lastLogIndex());
            String votedFor = meta.votedFor();
            boolean canVote = (votedFor == null || votedFor.equals(req.candidateId()));

            if (canVote && logOk) {
                meta.set(meta.currentTerm(), req.candidateId());
                resetElectionTimer();
                result.complete(new RequestVoteResponse(meta.currentTerm(), true));
            } else {
                result.complete(new RequestVoteResponse(meta.currentTerm(), false));
            }
        });
        return result;
    }

    /**
     * Safety (Raft Section 5.4.1): a candidate can only win if its log is at least as
     * up-to-date as the voter's. "Up-to-date" is defined by comparing (lastLogTerm, lastLogIndex):
     * higher term wins outright; on a term tie, longer log wins. This is what prevents a node
     * that missed committed entries from ever becoming leader and overwriting them.
     */
    private boolean isLogUpToDate(int candidateLastTerm, long candidateLastIndex) {
        int myLastTerm = log.lastTerm();
        long myLastIndex = log.lastIndex();
        if (candidateLastTerm != myLastTerm) return candidateLastTerm > myLastTerm;
        return candidateLastIndex >= myLastIndex;
    }

    // ------------------------------------------------------------------
    // AppendEntries RPC (Figure 2) -- also used as heartbeat when entries is empty
    // ------------------------------------------------------------------

    public CompletableFuture<AppendEntriesResponse> handleAppendEntries(AppendEntriesRequest req) {
        CompletableFuture<AppendEntriesResponse> result = new CompletableFuture<>();
        raftExecutor.submit(() -> {
            if (blockedPeers.contains(req.leaderId())) {
                result.completeExceptionally(new RuntimeException("partitioned"));
                return;
            }
            int myTerm = meta.currentTerm();

            if (req.term() < myTerm) {
                result.complete(new AppendEntriesResponse(myTerm, false, 0, id));
                return;
            }
            // Valid leader for a term >= ours: accept it as leader and reset our timer.
            if (req.term() > myTerm) {
                stepDown(req.term());
            } else if (role == Role.CANDIDATE) {
                role = Role.FOLLOWER;
            }
            currentLeaderId = req.leaderId();
            resetElectionTimer();

            // Log matching property check.
            if (req.prevLogIndex() > 0) {
                int termAtPrev = log.termAt(req.prevLogIndex());
                if (termAtPrev != req.prevLogTerm()) {
                    // Our log doesn't match at prevLogIndex -- reject, leader will back up.
                    result.complete(new AppendEntriesResponse(meta.currentTerm(), false, log.lastIndex(), id));
                    return;
                }
            }

            // Append any new entries, resolving conflicts by truncating first.
            long insertIndex = req.prevLogIndex() + 1;
            for (LogEntry e : req.entries()) {
                if (insertIndex <= log.lastIndex()) {
                    int existingTerm = log.termAt(insertIndex);
                    if (existingTerm != e.term()) {
                        // Conflict: an existing uncommitted (by definition -- see safety note
                        // below) entry disagrees with the leader. Truncate from here and take
                        // the leader's version. A leader never overwrites a *committed* entry
                        // because commitIndex only ever advances past entries the leader itself
                        // has in its own log at that same index/term (see advanceCommitIndex).
                        log.truncateFrom(insertIndex);
                        log.appendAt(e);
                    }
                    // else: identical entry already present, nothing to do.
                } else {
                    log.appendAt(e);
                }
                insertIndex++;
            }

            if (req.leaderCommit() > commitIndex) {
                commitIndex = Math.min(req.leaderCommit(), log.lastIndex());
                applyCommitted();
            }

            emit(new RaftEvent(id, role, meta.currentTerm(), currentLeaderId, log.lastIndex(), commitIndex));
            result.complete(new AppendEntriesResponse(meta.currentTerm(), true, log.lastIndex(), id));
        });
        return result;
    }

    // ------------------------------------------------------------------
    // Election timeout / becoming a candidate
    // ------------------------------------------------------------------

    private void resetElectionTimer() {
        if (electionTimer != null) electionTimer.cancel(false);
        int timeout = MIN_ELECTION_TIMEOUT_MS + random.nextInt(MAX_ELECTION_TIMEOUT_MS - MIN_ELECTION_TIMEOUT_MS);
        electionTimer = scheduler.schedule(() -> raftExecutor.submit(this::startElection), timeout, TimeUnit.MILLISECONDS);
    }

    private void startElection() {
        if (role == Role.LEADER) return;
        role = Role.CANDIDATE;
        int newTerm = meta.currentTerm() + 1;
        meta.set(newTerm, id); // vote for self
        currentLeaderId = null;
        resetElectionTimer();

        emit(new RaftEvent(id, role, newTerm, currentLeaderId, log.lastIndex(), commitIndex));

        int votesNeeded = (peerIds.size() + 1) / 2 + 1; // majority including self
        AtomicInteger votesReceived = new AtomicInteger(1); // voted for self
        AtomicBoolean decided = new AtomicBoolean(false);

        RequestVoteRequest req = new RequestVoteRequest(newTerm, id, log.lastIndex(), log.lastTerm());

        for (String peer : peerIds) {
            if (blockedPeers.contains(peer)) continue;
            rpc.sendRequestVote(peer, req).whenComplete((resp, err) -> {
                raftExecutor.submit(() -> {
                    if (err != null) return; // unreachable peer -- Raft tolerates this
                    if (role != Role.CANDIDATE || meta.currentTerm() != newTerm) return; // stale response
                    if (resp.term() > meta.currentTerm()) {
                        stepDown(resp.term());
                        return;
                    }
                    if (resp.voteGranted()) {
                        int total = votesReceived.incrementAndGet();
                        if (total >= votesNeeded && decided.compareAndSet(false, true)) {
                            becomeLeader();
                        }
                    }
                });
            });
        }
    }

    private void becomeLeader() {
        if (role != Role.CANDIDATE) return;
        role = Role.LEADER;
        currentLeaderId = id;
        long lastIdx = log.lastIndex();
        for (String peer : peerIds) {
            nextIndex.put(peer, lastIdx + 1);
            matchIndex.put(peer, 0L);
        }
        nextIndex.put(id, lastIdx + 1);
        matchIndex.put(id, lastIdx);
        if (electionTimer != null) electionTimer.cancel(false);
        emit(new RaftEvent(id, role, meta.currentTerm(), currentLeaderId, log.lastIndex(), commitIndex));
        startHeartbeats();
    }

    private void stepDown(int newTerm) {
        boolean wasLeader = role == Role.LEADER;
        meta.set(newTerm, null);
        role = Role.FOLLOWER;
        currentLeaderId = null;
        if (wasLeader && heartbeatTimer != null) heartbeatTimer.cancel(false);
        resetElectionTimer();
        emit(new RaftEvent(id, role, newTerm, currentLeaderId, log.lastIndex(), commitIndex));
    }

    // ------------------------------------------------------------------
    // Leader: heartbeats + replication
    // ------------------------------------------------------------------

    private void startHeartbeats() {
        heartbeatTimer = scheduler.scheduleAtFixedRate(() -> raftExecutor.submit(this::replicateToAll),
                0, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    private void replicateToAll() {
        if (role != Role.LEADER) return;
        for (String peer : peerIds) {
            if (blockedPeers.contains(peer)) continue;
            replicateTo(peer);
        }
    }

    private void replicateTo(String peer) {
        long ni = nextIndex.getOrDefault(peer, log.lastIndex() + 1);

        // If the follower needs entries at or before our own compacted base, we no longer
        // HAVE those raw entries to send -- the only way to catch it up is to send it the
        // whole current state as of the snapshot instead.
        if (ni <= log.baseIndex()) {
            sendSnapshotTo(peer);
            return;
        }

        long prevLogIndex = ni - 1;
        int prevLogTerm = log.termAt(prevLogIndex);
        List<LogEntry> entries = log.entriesFrom(ni);
        int myTerm = meta.currentTerm();

        AppendEntriesRequest req = new AppendEntriesRequest(myTerm, id, prevLogIndex, prevLogTerm, entries, commitIndex);
        rpc.sendAppendEntries(peer, req).whenComplete((resp, err) -> {
            raftExecutor.submit(() -> {
                if (err != null) return; // unreachable -- will retry on next heartbeat tick
                if (role != Role.LEADER || meta.currentTerm() != myTerm) return;
                if (resp.term() > meta.currentTerm()) {
                    stepDown(resp.term());
                    return;
                }
                if (resp.success()) {
                    long newMatch = prevLogIndex + entries.size();
                    matchIndex.put(peer, newMatch);
                    nextIndex.put(peer, newMatch + 1);
                    advanceCommitIndex();
                } else {
                    // Log-matching conflict: back off nextIndex and retry next tick.
                    long back = Math.max(1, Math.min(ni - 1, resp.matchIndex()));
                    nextIndex.put(peer, back);
                }
            });
        });
    }

    /**
     * Sends the leader's current snapshot to a follower that has fallen behind our
     * compacted log base. On success, the follower has adopted the snapshot wholesale, so
     * we know its match/next index exactly -- no need to guess or back off.
     */
    private void sendSnapshotTo(String peer) {
        PersistentSnapshot.SnapshotRecord snap = snapshotStore.load().orElse(null);
        if (snap == null) return; // shouldn't happen if baseIndex > 0, but be defensive
        int myTerm = meta.currentTerm();
        InstallSnapshotRequest req = new InstallSnapshotRequest(myTerm, id, snap.lastIncludedIndex(), snap.lastIncludedTerm(), snap.stateData());
        rpc.sendInstallSnapshot(peer, req).whenComplete((resp, err) -> {
            raftExecutor.submit(() -> {
                if (err != null) return; // unreachable -- will retry next tick
                if (role != Role.LEADER || meta.currentTerm() != myTerm) return;
                if (resp.term() > meta.currentTerm()) {
                    stepDown(resp.term());
                    return;
                }
                matchIndex.put(peer, snap.lastIncludedIndex());
                nextIndex.put(peer, snap.lastIncludedIndex() + 1);
                advanceCommitIndex();
            });
        });
    }

    /**
     * Leader advances commitIndex to the highest N such that a majority of matchIndex[]
     * entries are >= N AND log[N].term == currentTerm. That second condition (Raft Section
     * 5.4.2) is critical: a leader must never commit an entry from a *previous* term purely
     * by counting replicas -- it can only commit it indirectly, by committing a later entry
     * from its own term (which implicitly commits everything before it via the log matching
     * property). Skipping this check is the single most common subtle bug in Raft
     * implementations and can lose committed data after a leader change.
     */
    private void advanceCommitIndex() {
        long lastIdx = log.lastIndex();
        for (long n = lastIdx; n > commitIndex; n--) {
            if (log.termAt(n) != meta.currentTerm()) continue; // only commit current-term entries directly
            int count = 1; // self
            for (String peer : peerIds) {
                if (matchIndex.getOrDefault(peer, 0L) >= n) count++;
            }
            if (count * 2 > peerIds.size() + 1) {
                commitIndex = n;
                applyCommitted();
                emit(new RaftEvent(id, role, meta.currentTerm(), currentLeaderId, log.lastIndex(), commitIndex));
                break;
            }
        }
    }

    /**
     * Follower-side handling of a leader's InstallSnapshot RPC. Wholesale-replaces our
     * state machine and log with what the snapshot represents -- this is only ever safe
     * because the leader only sends a snapshot when it no longer has the raw entries we'd
     * need to catch up any other way, meaning whatever we had is either missing history
     * the leader already compacted, or divergent and about to be superseded regardless.
     */
    public CompletableFuture<InstallSnapshotResponse> handleInstallSnapshot(InstallSnapshotRequest req) {
        CompletableFuture<InstallSnapshotResponse> result = new CompletableFuture<>();
        raftExecutor.submit(() -> {
            if (blockedPeers.contains(req.leaderId())) {
                result.completeExceptionally(new RuntimeException("partitioned"));
                return;
            }
            int myTerm = meta.currentTerm();
            if (req.term() < myTerm) {
                result.complete(new InstallSnapshotResponse(myTerm));
                return;
            }
            if (req.term() > myTerm) {
                stepDown(req.term());
            }
            currentLeaderId = req.leaderId();
            resetElectionTimer();

            // Ignore a stale/duplicate snapshot that wouldn't actually advance us -- e.g. a
            // retried RPC after we already installed this same (or a newer) snapshot.
            if (req.lastIncludedIndex() <= lastApplied) {
                result.complete(new InstallSnapshotResponse(meta.currentTerm()));
                return;
            }

            stateMachine.restoreFromSnapshot(req.data());
            snapshotStore.save(req.lastIncludedIndex(), req.lastIncludedTerm(), req.data());
            log.resetToSnapshot(req.lastIncludedIndex(), req.lastIncludedTerm());
            lastApplied = req.lastIncludedIndex();
            if (commitIndex < req.lastIncludedIndex()) commitIndex = req.lastIncludedIndex();

            emit(new RaftEvent(id, role, meta.currentTerm(), currentLeaderId, log.lastIndex(), commitIndex));
            result.complete(new InstallSnapshotResponse(meta.currentTerm()));
        });
        return result;
    }

    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            log.get(lastApplied).ifPresent(stateMachine::apply);
        }
        maybeCompact();
    }

    /**
     * Once this node has applied enough entries beyond its current snapshot base, folds
     * everything up to lastApplied into a fresh snapshot and discards the raw log entries
     * that produced it. Every node does this independently based on its own applied
     * progress -- there's no coordination needed, since a snapshot only ever needs to
     * cover state this node has itself already durably applied.
     */
    private void maybeCompact() {
        long compactable = lastApplied - log.baseIndex();
        if (compactable < SNAPSHOT_THRESHOLD) return;
        int termAtLastApplied = log.termAt(lastApplied);
        if (termAtLastApplied <= 0) return; // defensive; shouldn't happen for an already-applied index
        String stateData = stateMachine.snapshot();
        snapshotStore.save(lastApplied, termAtLastApplied, stateData);
        log.compact(lastApplied, termAtLastApplied);
    }

    public record RaftEvent(String nodeId, Role role, int term, String leaderId, long logSize, long commitIndex) {}
}
