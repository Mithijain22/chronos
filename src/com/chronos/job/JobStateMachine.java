package com.chronos.job;

import com.chronos.raft.LogEntry;
import com.chronos.raft.StateMachine;
import com.chronos.util.Json;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Applies committed job commands (already agreed on by the whole Raft cluster, in the
 * same order, on every node) to an in-memory job map. Every node runs this identically,
 * so every node's view of job state converges -- that's the whole point of routing job
 * transitions through Raft instead of just mutating state directly on the leader.
 *
 * Idempotency / fencing: START, COMPLETE, and FAIL all carry the `version` the worker
 * was handed at assignment time. If a job has since been reassigned (version bumped),
 * a late report from the original (possibly not-actually-dead, just slow) worker carries
 * the old version and is silently ignored here -- this is what prevents double execution
 * when a worker's heartbeat times out right as it was about to finish.
 */
public final class JobStateMachine implements StateMachine {

    private final Map<String, Job> jobs = new ConcurrentHashMap<>();
    private final List<Consumer<Job>> listeners = new CopyOnWriteArrayList<>();

    public void addListener(Consumer<Job> l) { listeners.add(l); }
    private void notifyListeners(Job j) { for (var l : listeners) l.accept(j); }

    @Override
    public void apply(LogEntry entry) {
        Map<String, Object> cmd = JobCommand.parse(entry.command());
        String type = Json.asString(cmd.get("type"));
        String jobId = Json.asString(cmd.get("jobId"));
        long now = Json.asLong(cmd.get("ts"));

        switch (type) {
            case JobCommand.SUBMIT -> {
                Job job = new Job(jobId, Json.asString(cmd.get("payload")), JobState.PENDING,
                        null, 0, null, null, now, now);
                jobs.put(jobId, job);
                notifyListeners(job);
            }
            case JobCommand.ASSIGN -> {
                Job job = jobs.get(jobId);
                if (job == null) return; // shouldn't happen, but be defensive
                long newVersion = Json.asLong(cmd.get("version"));
                String workerId = Json.asString(cmd.get("workerId"));
                Job updated = new Job(job.id(), job.payload(), JobState.ASSIGNED, workerId, newVersion,
                        null, null, job.createdAt(), now);
                jobs.put(jobId, updated);
                notifyListeners(updated);
            }
            case JobCommand.START -> {
                Job job = jobs.get(jobId);
                if (job == null) return;
                long version = Json.asLong(cmd.get("version"));
                if (version != job.version()) return; // stale/fenced-off report, ignore
                Job updated = job.withState(JobState.RUNNING, now);
                jobs.put(jobId, updated);
                notifyListeners(updated);
            }
            case JobCommand.COMPLETE -> {
                Job job = jobs.get(jobId);
                if (job == null) return;
                long version = Json.asLong(cmd.get("version"));
                if (version != job.version()) return; // fenced off -- do not let a stale worker "complete" a reassigned job
                Job updated = new Job(job.id(), job.payload(), JobState.COMPLETED, job.assignedWorker(), job.version(),
                        Json.asString(cmd.get("result")), null, job.createdAt(), now);
                jobs.put(jobId, updated);
                notifyListeners(updated);
            }
            case JobCommand.FAIL -> {
                Job job = jobs.get(jobId);
                if (job == null) return;
                long version = Json.asLong(cmd.get("version"));
                if (version != job.version()) return;
                Job updated = new Job(job.id(), job.payload(), JobState.FAILED, job.assignedWorker(), job.version(),
                        null, Json.asString(cmd.get("error")), job.createdAt(), now);
                jobs.put(jobId, updated);
                notifyListeners(updated);
            }
            default -> throw new IllegalArgumentException("Unknown job command type: " + type);
        }
    }

    public Job get(String jobId) { return jobs.get(jobId); }

    public List<Job> all() { return List.copyOf(jobs.values()); }

    public List<Job> withState(JobState state) {
        return jobs.values().stream().filter(j -> j.state() == state).toList();
    }

    public List<Job> assignedTo(String workerId) {
        return jobs.values().stream()
                .filter(j -> workerId.equals(j.assignedWorker()) && (j.state() == JobState.ASSIGNED || j.state() == JobState.RUNNING))
                .toList();
    }

    // ------------------------------------------------------------------
    // Snapshotting: capture/restore the entire job map so RaftNode can compact its log
    // once every node has independently applied entries up through some index. The
    // snapshot only needs to capture the STATE (current job map), not the history of
    // commands that produced it -- that's the whole point of a snapshot vs. a log.
    // ------------------------------------------------------------------

    @Override
    public String snapshot() {
        Map<String, Object> m = new java.util.LinkedHashMap<>();
        for (var e : jobs.entrySet()) {
            m.put(e.getKey(), e.getValue().toMap());
        }
        return Json.write(m);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void restoreFromSnapshot(String snapshotData) {
        jobs.clear();
        if (snapshotData == null || snapshotData.isBlank()) return;
        Map<String, Object> m = Json.parseObject(snapshotData);
        for (var e : m.entrySet()) {
            Job job = Job.fromMap((Map<String, Object>) e.getValue());
            jobs.put(e.getKey(), job);
        }
    }
}
