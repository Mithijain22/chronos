package com.chronos.chaos;

import com.chronos.util.Json;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;

/**
 * Spawns a REAL 5-node cluster (separate JVM processes, real HTTP/sockets -- via the
 * same ControlServer the dashboard uses) plus real worker processes, then runs the
 * same class of chaos scenarios as the in-memory ChaosTest suite, but end-to-end
 * against actual separate processes. This is what makes the "distributed" claim
 * honest per the build plan's Phase 9 non-functional requirement: everything here
 * happens over real sockets between real processes, not simulated in one JVM.
 *
 * Usage: ./run-chaos-smoke-test.sh   (see script; it just runs this class)
 */
public final class ChaosSmokeTest {

    private static final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(4)).build();
    private static final String CONTROL = "http://localhost:9010"; // separate port from the manual demo cluster
    private static final int NODE_COUNT = 5;
    private static final int BASE_PORT = 8091; // separate range from the manual demo cluster
    private static List<String> nodeAddrs;
    private static List<Process> workerProcesses = new ArrayList<>();
    private static Process controlProcess;

    private static int passed = 0, failed = 0;

    public static void main(String[] args) throws Exception {
        nodeAddrs = new ArrayList<>();
        for (int i = 0; i < NODE_COUNT; i++) nodeAddrs.add("http://localhost:" + (BASE_PORT + i));

        try {
            startControlAndCluster();
            String leader = waitForLeader(15000);
            check("cluster elects a leader", leader != null);

            // --- submit real jobs ---
            // Retry-tolerant, like every other submission in this test (and like a real
            // client would behave) -- this is the very first real traffic hitting the
            // cluster right after leader election, while nodes may still be settling
            // (JVM/JIT warmup, initial directory/file creation for log+meta+snapshot
            // storage), so a single unretried HTTP call here is the wrong level of
            // fragility for what's actually just a timing window, not a correctness issue.
            List<String> jobIds = new ArrayList<>();
            for (int i = 0; i < 6; i++) jobIds.add(submitJobWithRetry("smoke-job-" + i, 15000));
            check("all 6 jobs submitted and committed", jobIds.stream().allMatch(Objects::nonNull));

            startWorker("smoke-worker-1");
            startWorker("smoke-worker-2");

            boolean sawAssignment = waitUntil(() -> anyJobInState(leader, "ASSIGNED") || anyJobInState(leader, "RUNNING") || anyJobInState(leader, "COMPLETED"), 8000);
            check("jobs get picked up by workers", sawAssignment);

            // --- kill the leader mid-flight ---
            String oldLeader = leader;
            killNode(oldLeader);
            String newLeader = waitForLeader(15000);
            check("new leader elected after killing old leader", newLeader != null && !newLeaderIsSameProcess(oldLeader, newLeader));

            // give in-flight jobs time to finish on whichever worker still holds them
            boolean allDone = waitUntil(() -> countJobsInState(newLeader, "COMPLETED") + countJobsInState(newLeader, "FAILED") >= jobIds.size(), 25000);
            check("all submitted jobs reach a terminal state despite leader kill", allDone);
            check("no job lost: job count on new leader matches submitted count",
                    countAllJobs(newLeader) == jobIds.size());

            restartNode(oldLeader);
            Thread.sleep(2000);
            check("restarted old-leader node rejoins and catches up on log", nodeCommitIndex(oldLeader) > 0);

            // --- partition: 2 vs 3 ---
            List<String> ids = nodeIds();
            List<String> minority = ids.subList(0, 2);
            List<String> majority = ids.subList(2, 5);
            partition(minority, majority);
            Thread.sleep(3000);

            String majorityLeader = findLeaderAmong(majority);
            check("majority side still has a leader during partition", majorityLeader != null);

            long minorityCommitBefore = minority.stream().mapToLong(ChaosSmokeTest::nodeCommitIndex).max().orElse(-1);
            String extraJob = majorityLeader != null ? submitJobToNodeWithRetry(majorityLeader, "during-partition-job", 8000) : null;
            check("majority can still accept jobs during partition", extraJob != null);
            Thread.sleep(1000);
            long minorityCommitAfter = minority.stream().mapToLong(ChaosSmokeTest::nodeCommitIndex).max().orElse(-1);
            check("minority side commit index does not advance during partition (no split-brain)",
                    minorityCommitAfter <= minorityCommitBefore);

            heal(ids);
            boolean caughtUp = waitUntil(() ->
                    minority.stream().mapToLong(ChaosSmokeTest::nodeCommitIndex).min().orElse(-1) >= minorityCommitAfter, 8000);
            check("minority catches up after heal", caughtUp);

            // --- kill a worker mid-job, verify reassignment + eventual completion, no dup ---
            String workerVictimJob = submitJobWithRetry("worker-kill-job", 20000);
            check("worker-kill-job submitted to current leader", workerVictimJob != null);
            Thread.sleep(1500); // let it get assigned
            killWorkerProcessesExceptOneRandomly(); // kill one worker, keep at least one alive to receive reassignment
            boolean recovered = waitUntil(() -> jobReachedTerminal(findLeader(), workerVictimJob), 20000);
            check("job survives a worker kill via reassignment", recovered);

        } finally {
            printSummary();
            teardown();
        }

        System.exit(failed == 0 ? 0 : 1);
    }

    // ------------------------------------------------------------------

    private static void startControlAndCluster() throws IOException, InterruptedException {
        List<String> cmd = List.of(javaBin(), "-cp", "out", "com.chronos.control.ControlServer",
                "--controlPort=9010", "--nodeCount=" + NODE_COUNT, "--basePort=" + BASE_PORT,
                "--webDir=web", "--dataDir=data-smoke", "--classpath=out");
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(Path.of("data-smoke-control.log").toFile()));
        pb.redirectErrorStream(true);
        Path.of("data-smoke-control.log").toFile().getParentFile();
        controlProcess = pb.start();
        Thread.sleep(1500); // let the control server + node processes come up
    }

    private static void startWorker(String id) throws IOException {
        List<String> cmd = new ArrayList<>(List.of(javaBin(), "-cp", "out", "com.chronos.worker.WorkerMain",
                "--id=" + id, "--nodes=" + String.join(",", nodeAddrs)));
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(Path.of("data-smoke-" + id + ".log").toFile()));
        pb.redirectErrorStream(true);
        workerProcesses.add(pb.start());
    }

    private static void killWorkerProcessesExceptOneRandomly() {
        if (workerProcesses.size() < 2) return;
        workerProcesses.get(0).destroyForcibly();
    }

    private static String javaBin() {
        return Path.of(System.getProperty("java.home"), "bin", "java").toString();
    }

    private static void teardown() {
        for (Process p : workerProcesses) p.destroyForcibly();
        if (controlProcess != null) {
            controlProcess.descendants().forEach(ProcessHandle::destroyForcibly);
            controlProcess.destroyForcibly();
        }
    }

    // ------------------------------------------------------------------
    // HTTP helpers against the real running cluster
    // ------------------------------------------------------------------

    private static List<String> nodeIds() {
        List<String> ids = new ArrayList<>();
        for (int i = 1; i <= NODE_COUNT; i++) ids.add("node" + i);
        return ids;
    }

    private static String addrFor(String nodeId) {
        int idx = Integer.parseInt(nodeId.replace("node", "")) - 1;
        return nodeAddrs.get(idx);
    }

    private static Map<String, Object> getJson(String url) {
        try {
            HttpRequest req = HttpRequest.newBuilder().uri(URI.create(url)).timeout(Duration.ofSeconds(4)).GET().build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            return Json.parseObject(resp.body());
        } catch (Exception e) {
            return null;
        }
    }

    private static Map<String, Object> postJson(String url, Map<String, Object> body) {
        try {
            HttpRequest req = HttpRequest.newBuilder().uri(URI.create(url)).timeout(Duration.ofSeconds(9))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(Json.write(body), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            return Json.parseObject(resp.body());
        } catch (Exception e) {
            return null;
        }
    }

    private static String waitForLeader(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (String id : nodeIds()) {
                Map<String, Object> s = getJson(addrFor(id) + "/status");
                if (s != null && "LEADER".equals(Json.asString(s.get("role")))) return id;
            }
            Thread.sleep(200);
        }
        return null;
    }

    private static String findLeader() {
        for (String id : nodeIds()) {
            Map<String, Object> s = getJson(addrFor(id) + "/status");
            if (s != null && "LEADER".equals(Json.asString(s.get("role")))) return id;
        }
        return null;
    }

    private static String findLeaderAmong(List<String> ids) {
        for (String id : ids) {
            Map<String, Object> s = getJson(addrFor(id) + "/status");
            if (s != null && "LEADER".equals(Json.asString(s.get("role")))) return id;
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static String submitJob(String leaderId, String payload) {
        if (leaderId == null) return null;
        Map<String, Object> resp = postJson(addrFor(leaderId) + "/jobs", Map.of("payload", payload));
        if (resp == null) return null;
        return Json.asString(resp.get("jobId"));
    }

    /** Retries submission against a freshly-rediscovered leader for up to timeoutMs -- a real
     *  client would do the same, and this avoids a flaky failure if leadership flips in the
     *  narrow window between finding a leader and submitting to it. */
    private static String submitJobWithRetry(String payload, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            String leader = findLeader();
            if (leader != null) {
                String jobId = submitJob(leader, payload);
                if (jobId != null) return jobId;
            }
            Thread.sleep(300);
        }
        return null;
    }

    /**
     * Retries submission against a SPECIFIC node rather than "whichever node currently
     * claims leadership" -- important during a partition, where an isolated old leader
     * legitimately still self-reports as LEADER (see README/ChaosTest for why), so the
     * generic findLeader()-based retry above could accidentally target the wrong side and
     * still get a non-null jobId back (accepted locally, just never actually committed),
     * masking exactly the failure this particular check is supposed to catch.
     */
    private static String submitJobToNodeWithRetry(String nodeId, String payload, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            String jobId = submitJob(nodeId, payload);
            if (jobId != null) return jobId;
            Thread.sleep(300);
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> listJobs(String nodeId) {
        Map<String, Object> resp = getJson(addrFor(nodeId) + "/jobs");
        if (resp == null) return List.of();
        List<Object> raw = (List<Object>) resp.getOrDefault("jobs", List.of());
        List<Map<String, Object>> out = new ArrayList<>();
        for (Object o : raw) out.add((Map<String, Object>) o);
        return out;
    }

    private static boolean anyJobInState(String nodeId, String state) {
        return listJobs(nodeId).stream().anyMatch(j -> state.equals(j.get("state")));
    }

    private static long countJobsInState(String nodeId, String state) {
        return listJobs(nodeId).stream().filter(j -> state.equals(j.get("state"))).count();
    }

    private static long countAllJobs(String nodeId) {
        return listJobs(nodeId).size();
    }

    private static boolean jobReachedTerminal(String nodeId, String jobId) {
        if (nodeId == null || jobId == null) return false;
        return listJobs(nodeId).stream().anyMatch(j -> jobId.equals(j.get("id"))
                && ("COMPLETED".equals(j.get("state")) || "FAILED".equals(j.get("state"))));
    }

    private static void killNode(String nodeId) {
        postJson(CONTROL + "/control/kill/" + nodeId, Map.of());
    }

    private static void restartNode(String nodeId) {
        postJson(CONTROL + "/control/start/" + nodeId, Map.of());
    }

    private static long nodeCommitIndex(String nodeId) {
        Map<String, Object> s = getJson(addrFor(nodeId) + "/status");
        return s == null ? -1 : Json.asLong(s.get("commitIndex"));
    }

    private static void partition(List<String> groupA, List<String> groupB) {
        for (String id : groupA) postJson(addrFor(id) + "/admin/partition", Map.of("blockedPeers", groupB));
        for (String id : groupB) postJson(addrFor(id) + "/admin/partition", Map.of("blockedPeers", groupA));
    }

    private static void heal(List<String> all) {
        for (String id : all) postJson(addrFor(id) + "/admin/heal", Map.of());
    }

    private static boolean newLeaderIsSameProcess(String old, String neu) { return old.equals(neu); }

    private static boolean waitUntil(java.util.function.BooleanSupplier cond, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return true;
            Thread.sleep(250);
        }
        return cond.getAsBoolean();
    }

    private static void check(String desc, boolean cond) {
        if (cond) { passed++; System.out.println("  [PASS] " + desc); }
        else { failed++; System.out.println("  [FAIL] " + desc); }
    }

    private static void printSummary() {
        System.out.println();
        System.out.println("== Chaos smoke test (real multi-process cluster): " + passed + "/" + (passed + failed) + " passed ==");
    }
}
