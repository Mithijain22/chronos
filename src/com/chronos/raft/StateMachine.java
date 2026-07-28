package com.chronos.raft;

/**
 * The Raft core knows nothing about "jobs" -- it only knows about opaque committed log
 * entries. The job-scheduling layer implements this to apply committed entries to its
 * own state (job map). This is the seam that keeps the two modules decoupled: the raft
 * package never imports anything from com.chronos.job.
 *
 * snapshot()/restoreFromSnapshot() exist so RaftNode can compact its log: once every
 * node has independently applied entries up through some index, the raw log entries
 * below that index are no longer needed -- what matters is the STATE those entries
 * produced, which this interface lets RaftNode capture (snapshot) and later restore
 * from (restoreFromSnapshot), either on its own restart or when a lagging follower
 * needs to be caught up via InstallSnapshot instead of replaying history the leader
 * itself has already discarded.
 */
public interface StateMachine {
    void apply(LogEntry entry);

    /** Serializes the current state to a string suitable for durable storage. */
    String snapshot();

    /** Replaces the current state entirely with what a previous snapshot() call captured. */
    void restoreFromSnapshot(String snapshotData);
}
