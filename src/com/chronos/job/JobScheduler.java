package com.chronos.job;

import com.chronos.raft.RaftNode;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs on every node, but its background loop only takes action while that node
 * believes it is the Raft leader (raftNode.isLeader()). If a node wrongly believes
 * it's leader (e.g. it's actually partitioned away), any command it submits simply
 * never commits -- see RaftNode.submit -- so this needs no separate distributed lock;
 * Raft's own commit rule is the safety mechanism.
 *
 * Worker liveness (heartbeats) is deliberately NOT routed through Raft: it's ephemeral
 * information ("is worker X currently reachable"), not state that needs to survive a
 * leader crash. Only the *decisions* made because of a timeout (reassigning a job) go
 * through Raft, because that decision does need to be durable and agreed-upon.
 */
public final class JobScheduler {

    private static final long WORKER_TIMEOUT_MS = 4000;
    private static final long TICK_MS = 500;

    private final RaftNode raftNode;
    private final JobStateMachine stateMachine;
    private final Map<String, Long> lastHeartbeat = new ConcurrentHashMap<>();
    private final Set<String> knownWorkers = ConcurrentHashMap.newKeySet();
    private final Set<String> assignmentInFlight = ConcurrentHashMap.newKeySet();
    private final AtomicInteger roundRobin = new AtomicInteger(0);
    private final ScheduledExecutorService scheduler;

    public JobScheduler(RaftNode raftNode, JobStateMachine stateMachine) {
        this.raftNode = raftNode;
        this.stateMachine = stateMachine;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "job-scheduler-" + raftNode.id());
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::tick, TICK_MS, TICK_MS, TimeUnit.MILLISECONDS);
    }

    public void stop() { scheduler.shutdownNow(); }

    // ------------------------------------------------------------------
    // Client / worker facing API
    // ------------------------------------------------------------------

    public CompletableFuture<RaftNode.SubmitResult> submitJob(String payload) {
        String jobId = UUID.randomUUID().toString();
        return raftNode.submit(JobCommand.submit(jobId, payload, System.currentTimeMillis()))
                .thenApply(r -> r); // jobId is embedded in the command; caller reads it back via listJobs or we return it separately
    }

    /** Returns the jobId alongside the raft submit result so callers don't have to parse the command back out. */
    public record SubmitJobResult(String jobId, boolean accepted, long index, String leaderHint) {}

    public CompletableFuture<SubmitJobResult> submitJobWithId(String payload) {
        String jobId = UUID.randomUUID().toString();
        return raftNode.submit(JobCommand.submit(jobId, payload, System.currentTimeMillis()))
                .thenApply(r -> new SubmitJobResult(jobId, r.accepted(), r.index(), r.leaderHint()));
    }

    public void registerWorker(String workerId) {
        knownWorkers.add(workerId);
        lastHeartbeat.put(workerId, System.currentTimeMillis());
    }

    public void heartbeat(String workerId) {
        knownWorkers.add(workerId);
        lastHeartbeat.put(workerId, System.currentTimeMillis());
    }

    public List<Job> jobsAssignedTo(String workerId) {
        return stateMachine.assignedTo(workerId);
    }

    public CompletableFuture<RaftNode.SubmitResult> reportStart(String jobId, String workerId, long version) {
        return raftNode.submit(JobCommand.start(jobId, workerId, version, System.currentTimeMillis()));
    }

    public CompletableFuture<RaftNode.SubmitResult> reportComplete(String jobId, String workerId, long version, String result) {
        return raftNode.submit(JobCommand.complete(jobId, workerId, version, result, System.currentTimeMillis()));
    }

    public CompletableFuture<RaftNode.SubmitResult> reportFail(String jobId, String workerId, long version, String error) {
        return raftNode.submit(JobCommand.fail(jobId, workerId, version, error, System.currentTimeMillis()));
    }

    public JobStateMachine stateMachine() { return stateMachine; }

    public Map<String, Object> workerStatus() {
        Map<String, Object> m = new LinkedHashMap<>();
        long now = System.currentTimeMillis();
        for (String w : knownWorkers) {
            long last = lastHeartbeat.getOrDefault(w, 0L);
            m.put(w, Map.of("lastHeartbeatMsAgo", now - last, "alive", (now - last) < WORKER_TIMEOUT_MS));
        }
        return m;
    }

    // ------------------------------------------------------------------
    // Background loop: assign pending jobs, detect and reassign timed-out workers
    // ------------------------------------------------------------------

    private void tick() {
        if (!raftNode.isLeader()) return;
        try {
            assignPendingJobs();
            reassignTimedOutJobs();
        } catch (Exception e) {
            System.err.println("[job-scheduler] tick error: " + e);
        }
    }

    private List<String> liveWorkers() {
        long now = System.currentTimeMillis();
        List<String> live = new ArrayList<>();
        for (String w : knownWorkers) {
            Long last = lastHeartbeat.get(w);
            if (last != null && now - last < WORKER_TIMEOUT_MS) live.add(w);
        }
        Collections.sort(live); // stable ordering for round-robin
        return live;
    }

    private void assignPendingJobs() {
        List<String> live = liveWorkers();
        if (live.isEmpty()) return;
        for (Job job : stateMachine.withState(JobState.PENDING)) {
            if (!assignmentInFlight.add(job.id())) continue; // already being assigned, don't double-submit
            String worker = live.get(Math.floorMod(roundRobin.getAndIncrement(), live.size()));
            raftNode.submit(JobCommand.assign(job.id(), worker, job.version() + 1, System.currentTimeMillis()))
                    .whenComplete((r, err) -> assignmentInFlight.remove(job.id()));
        }
    }

    private void reassignTimedOutJobs() {
        List<String> live = liveWorkers();
        long now = System.currentTimeMillis();
        List<Job> inFlightJobs = new ArrayList<>(stateMachine.withState(JobState.ASSIGNED));
        inFlightJobs.addAll(stateMachine.withState(JobState.RUNNING));
        for (Job job : inFlightJobs) {
            if (job.assignedWorker() == null) continue;
            Long last = lastHeartbeat.get(job.assignedWorker());
            boolean timedOut = last == null || (now - last) >= WORKER_TIMEOUT_MS;
            if (!timedOut) continue;
            if (!assignmentInFlight.add(job.id())) continue;
            List<String> candidates = new ArrayList<>(live);
            candidates.remove(job.assignedWorker());
            if (candidates.isEmpty()) { assignmentInFlight.remove(job.id()); continue; } // nobody else to give it to yet
            String worker = candidates.get(Math.floorMod(roundRobin.getAndIncrement(), candidates.size()));
            // Bumping the version here is the fencing token: if the original worker was actually
            // just slow (not dead) and later reports START/COMPLETE with the OLD version, the
            // state machine will reject it -- see JobStateMachine.
            raftNode.submit(JobCommand.assign(job.id(), worker, job.version() + 1, System.currentTimeMillis()))
                    .whenComplete((r, err) -> assignmentInFlight.remove(job.id()));
        }
    }
}
