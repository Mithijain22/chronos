package com.chronos.worker;

import com.chronos.util.Json;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A worker process pulls its assigned jobs from whichever node is currently leader,
 * "executes" them (simulated with a sleep proportional to payload length so the demo
 * has visible in-flight time), and reports state transitions back -- which themselves
 * go through Raft on the server side, so all nodes agree on job status.
 *
 * Usage:
 *   java -cp out com.chronos.worker.WorkerMain --id=worker1 \
 *       --nodes=http://localhost:8081,http://localhost:8082,http://localhost:8083,http://localhost:8084,http://localhost:8085
 */
public final class WorkerMain {

    private static final Duration REQ_TIMEOUT = Duration.ofMillis(4000);
    private static final long HEARTBEAT_INTERVAL_MS = 1000;
    private static final long POLL_INTERVAL_MS = 700;

    private final String workerId;
    private final List<String> nodeAddresses;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(REQ_TIMEOUT).build();
    private volatile String knownLeaderAddress = null;
    private final Set<String> inProgress = ConcurrentHashMap.newKeySet();

    public WorkerMain(String workerId, List<String> nodeAddresses) {
        this.workerId = workerId;
        this.nodeAddresses = nodeAddresses;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parseArgs(args);
        String id = opts.getOrDefault("id", "worker-" + UUID.randomUUID().toString().substring(0, 6));
        String nodesSpec = opts.get("nodes");
        if (nodesSpec == null) throw new IllegalArgumentException("Missing required --nodes=http://host:port,... argument");
        List<String> nodes = Arrays.asList(nodesSpec.split(","));

        WorkerMain worker = new WorkerMain(id, nodes);
        worker.run();
    }

    public void run() throws Exception {
        System.out.println("Worker '" + workerId + "' starting, cluster nodes: " + nodeAddresses);
        register();

        Thread heartbeatThread = new Thread(this::heartbeatLoop, "heartbeat-" + workerId);
        heartbeatThread.setDaemon(true);
        heartbeatThread.start();

        while (true) {
            try {
                pollAndExecute();
            } catch (Exception e) {
                System.err.println("[" + workerId + "] poll error: " + e);
            }
            Thread.sleep(POLL_INTERVAL_MS);
        }
    }

    private void heartbeatLoop() {
        while (true) {
            try {
                postJson(findAnyReachableNode(), "/workers/heartbeat", Map.of("workerId", workerId));
            } catch (Exception e) {
                // best-effort; will retry next tick
            }
            try { Thread.sleep(HEARTBEAT_INTERVAL_MS); } catch (InterruptedException e) { return; }
        }
    }

    private void register() throws Exception {
        String node = findAnyReachableNode();
        postJson(node, "/workers/register", Map.of("workerId", workerId));
        System.out.println("[" + workerId + "] registered with " + node);
    }

    @SuppressWarnings("unchecked")
    private void pollAndExecute() throws Exception {
        String node = knownLeaderAddress != null ? knownLeaderAddress : findAnyReachableNode();
        Map<String, Object> resp;
        try {
            resp = getJson(node, "/workers/assigned?workerId=" + workerId);
        } catch (Exception e) {
            knownLeaderAddress = null;
            node = findAnyReachableNode();
            resp = getJson(node, "/workers/assigned?workerId=" + workerId);
        }
        List<Object> jobs = (List<Object>) resp.getOrDefault("jobs", List.of());
        for (Object o : jobs) {
            Map<String, Object> job = (Map<String, Object>) o;
            String jobId = Json.asString(job.get("id"));
            String state = Json.asString(job.get("state"));
            long version = Json.asLong(job.get("version"));
            if (!inProgress.add(jobId + "@" + version)) continue; // already handling this assignment
            String payload = Json.asString(job.get("payload"));
            Thread t = new Thread(() -> executeJob(jobId, version, payload), "exec-" + jobId.substring(0, 8));
            t.setDaemon(true);
            t.start();
        }
    }

    private void executeJob(String jobId, long version, String payload) {
        String key = jobId + "@" + version;
        try {
            report(jobId, "start", Map.of("workerId", workerId, "version", version));
            System.out.println("[" + workerId + "] started job " + jobId + " (v" + version + "): " + payload);

            // Simulate work: 2-6 seconds, long enough to be visible in the dashboard and to be
            // interruptible by a "kill worker" chaos action for the reassignment demo.
            long workMs = 2000 + (long) (Math.random() * 4000);
            Thread.sleep(workMs);

            report(jobId, "complete", Map.of("workerId", workerId, "version", version, "result", "done in " + workMs + "ms"));
            System.out.println("[" + workerId + "] completed job " + jobId);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            System.err.println("[" + workerId + "] job " + jobId + " failed: " + e);
            try {
                report(jobId, "fail", Map.of("workerId", workerId, "version", version, "error", String.valueOf(e)));
            } catch (Exception reportFailure) {
                // Couldn't even tell the server this job failed (e.g. cluster was mid-election
                // when both our attempts landed). We do NOT leave this job stuck: releasing the
                // in-progress marker below means that as long as the job is still ASSIGNED to us
                // (which it is, since we never got a chance to change its state), our own next
                // poll cycle will just pick it up and retry it -- self-healing without needing the
                // leader-side worker-timeout path at all. If some other transient error is at play
                // and this worker really is fine, this is simply a safe retry.
                System.err.println("[" + workerId + "] could not report failure for job " + jobId + " either: " + reportFailure);
            }
        } finally {
            inProgress.remove(key);
        }
    }

    @SuppressWarnings("unchecked")
    private void report(String jobId, String action, Map<String, Object> body) throws Exception {
        String node = knownLeaderAddress != null ? knownLeaderAddress : findAnyReachableNode();
        Map<String, Object> resp;
        try {
            resp = postJson(node, "/jobs/" + jobId + "/" + action, body);
        } catch (Exception connectionFailure) {
            // Our cached "leader" is unreachable (e.g. it was just killed) -- rediscover and retry
            // once before giving up. This is the fix for a real bug found via the multi-process
            // smoke test: without this, a worker whose cached leader address goes stale after a
            // leader kill would fail every subsequent report forever.
            knownLeaderAddress = null;
            node = findAnyReachableNode();
            resp = postJson(node, "/jobs/" + jobId + "/" + action, body);
        }
        if (Boolean.FALSE.equals(resp.get("accepted"))) {
            String hint = Json.asString(resp.get("leaderAddress"));
            if (hint != null) {
                knownLeaderAddress = hint;
                postJson(knownLeaderAddress, "/jobs/" + jobId + "/" + action, body);
            } else {
                // No hint (e.g. cluster is mid-election) -- clear cache so next call rediscovers.
                knownLeaderAddress = null;
                throw new RuntimeException("report rejected with no leader hint (cluster likely mid-election)");
            }
        } else {
            knownLeaderAddress = node;
        }
    }

    private String findAnyReachableNode() {
        // Prefer whichever node currently claims to be leader; fall back to first reachable node.
        for (String node : nodeAddresses) {
            try {
                Map<String, Object> status = getJson(node, "/status");
                String role = Json.asString(status.get("role"));
                if ("LEADER".equals(role)) { knownLeaderAddress = node; return node; }
            } catch (Exception ignored) {}
        }
        for (String node : nodeAddresses) {
            try {
                getJson(node, "/status");
                return node;
            } catch (Exception ignored) {}
        }
        throw new RuntimeException("No cluster node is currently reachable");
    }

    private Map<String, Object> getJson(String base, String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder().uri(URI.create(base + path)).timeout(REQ_TIMEOUT).GET().build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        return Json.parseObject(resp.body());
    }

    private Map<String, Object> postJson(String base, String path, Map<String, Object> body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder().uri(URI.create(base + path)).timeout(REQ_TIMEOUT)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(Json.write(body), StandardCharsets.UTF_8))
                .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        return Json.parseObject(resp.body());
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> m = new LinkedHashMap<>();
        for (String a : args) {
            if (!a.startsWith("--")) continue;
            int eq = a.indexOf('=');
            if (eq < 0) { m.put(a.substring(2), "true"); continue; }
            m.put(a.substring(2, eq), a.substring(eq + 1));
        }
        return m;
    }
}
