package com.chronos.bench;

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
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Measures real commit latency and throughput against the actual multi-process,
 * real-HTTP, real-fsync deployment (not the in-memory test harness), because a number
 * from the fast simulated network wouldn't mean anything -- the whole point is that
 * every commit here does real disk I/O and a real network round trip between separate
 * JVM processes, same as ChaosSmokeTest's cluster.
 *
 * Measures two scenarios:
 *   1. Steady state: full 5-node cluster healthy.
 *   2. Degraded: one follower killed (4/5 alive, still a majority) -- shows the system
 *      keeps working and roughly how much, if any, latency/throughput cost that carries.
 *
 * For each scenario: sequential round-trip commit latency (p50/p90/p99/max) and
 * concurrent throughput (multiple submitters in parallel).
 *
 * Usage: ./run-benchmark.sh
 */
public final class BenchmarkTool {

    private static final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(4)).build();
    private static final int NODE_COUNT = 5;
    private static final int BASE_PORT = 8101;
    private static final String CONTROL = "http://localhost:9020";
    private static List<String> nodeAddrs;

    private static final int WARMUP_SEQUENTIAL_OPS = 60;
    private static final int WARMUP_CONCURRENT_OPS = 60;
    private static final int SEQUENTIAL_OPS = 150;
    private static final int CONCURRENT_THREADS = 10;
    private static final int CONCURRENT_OPS_PER_THREAD = 20;

    private static Process controlProcess;

    public static void main(String[] args) throws Exception {
        nodeAddrs = new ArrayList<>();
        for (int i = 0; i < NODE_COUNT; i++) nodeAddrs.add("http://localhost:" + (BASE_PORT + i));

        try {
            startCluster();
            String leader = waitForLeader(20000);
            if (leader == null) throw new IllegalStateException("cluster never elected a leader");
            System.out.println("Cluster up, leader = " + leader);

            System.out.println();
            System.out.println("Warming up JIT + HTTP connection pools (" + WARMUP_SEQUENTIAL_OPS
                    + " sequential + " + WARMUP_CONCURRENT_OPS + " concurrent ops, discarded)...");
            runSequential(WARMUP_SEQUENTIAL_OPS, false);
            runConcurrent(CONCURRENT_THREADS, WARMUP_CONCURRENT_OPS / CONCURRENT_THREADS);

            System.out.println();
            System.out.println("=== Scenario 1: steady state (5/5 nodes alive) ===");
            Result seqHealthy = runSequential(SEQUENTIAL_OPS, true);
            printResult("Sequential commit latency, 5/5 alive", seqHealthy);
            Result concHealthy = runConcurrent(CONCURRENT_THREADS, CONCURRENT_OPS_PER_THREAD);
            printResult("Concurrent throughput, 5/5 alive", concHealthy);

            System.out.println();
            System.out.println("Killing one follower (leaving " + (NODE_COUNT - 1) + "/" + NODE_COUNT + " alive, still a majority)...");
            String victim = pickAFollower(leader);
            killNode(victim);
            Thread.sleep(1500); // let the cluster notice and settle
            System.out.println("Re-warming after topology change (20 ops, discarded)...");
            runSequential(20, false);

            System.out.println();
            System.out.println("=== Scenario 2: degraded (" + (NODE_COUNT - 1) + "/" + NODE_COUNT + " nodes alive, one follower down) ===");
            Result seqDegraded = runSequential(SEQUENTIAL_OPS, true);
            printResult("Sequential commit latency, " + (NODE_COUNT - 1) + "/" + NODE_COUNT + " alive", seqDegraded);
            Result concDegraded = runConcurrent(CONCURRENT_THREADS, CONCURRENT_OPS_PER_THREAD);
            printResult("Concurrent throughput, " + (NODE_COUNT - 1) + "/" + NODE_COUNT + " alive", concDegraded);

            System.out.println();
            System.out.println("=== Summary ===");
            System.out.printf("%-42s %10s %10s %10s %10s %14s%n", "Scenario", "p50 (ms)", "p90 (ms)", "p99 (ms)", "max (ms)", "throughput/s");
            printSummaryRow("Sequential, 5/5 alive", seqHealthy);
            printSummaryRow("Sequential, 4/5 alive", seqDegraded);
            printSummaryRow("Concurrent (" + CONCURRENT_THREADS + " threads), 5/5 alive", concHealthy);
            printSummaryRow("Concurrent (" + CONCURRENT_THREADS + " threads), 4/5 alive", concDegraded);

        } finally {
            teardown();
        }
    }

    // ------------------------------------------------------------------

    private record Result(List<Long> latenciesMs, long wallClockMs, int ops, int failures) {
        double throughputPerSec() { return ops == 0 ? 0 : ops / (wallClockMs / 1000.0); }
    }

    private static Result runSequential(int count, boolean record) throws Exception {
        List<Long> latencies = new ArrayList<>();
        int failures = 0;
        long start = System.currentTimeMillis();
        for (int i = 0; i < count; i++) {
            long t0 = System.nanoTime();
            boolean ok = submitAndConfirm("bench-seq-" + i + "-" + UUID.randomUUID());
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            if (ok) { if (record) latencies.add(elapsedMs); } else failures++;
        }
        long wall = System.currentTimeMillis() - start;
        return new Result(latencies, wall, count - failures, failures);
    }

    private static Result runConcurrent(int threads, int opsPerThread) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<List<Long>>> futures = new ArrayList<>();
        AtomicInteger failures = new AtomicInteger(0);
        long start = System.currentTimeMillis();
        for (int t = 0; t < threads; t++) {
            final int threadId = t;
            futures.add(pool.submit(() -> {
                List<Long> lat = new ArrayList<>();
                for (int i = 0; i < opsPerThread; i++) {
                    long t0 = System.nanoTime();
                    boolean ok = submitAndConfirm("bench-conc-" + threadId + "-" + i + "-" + UUID.randomUUID());
                    long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
                    if (ok) lat.add(elapsedMs); else failures.incrementAndGet();
                }
                return lat;
            }));
        }
        List<Long> all = new ArrayList<>();
        for (Future<List<Long>> f : futures) all.addAll(f.get());
        pool.shutdown();
        long wall = System.currentTimeMillis() - start;
        return new Result(all, wall, threads * opsPerThread - failures.get(), failures.get());
    }

    @SuppressWarnings("unchecked")
    private static boolean submitAndConfirm(String payload) {
        for (int attempt = 0; attempt < 5; attempt++) {
            String leader = findLeader();
            if (leader == null) { sleepQuiet(200); continue; }
            Map<String, Object> resp = postJson(addrFor(leader) + "/jobs", Map.of("payload", payload));
            if (resp == null) { sleepQuiet(100); continue; }
            if (Boolean.TRUE.equals(resp.get("committed"))) return true;
            sleepQuiet(100);
        }
        return false;
    }

    private static void printResult(String label, Result r) {
        List<Long> sorted = new ArrayList<>(r.latenciesMs());
        Collections.sort(sorted);
        System.out.printf("%s: %d ops (%d failed), %.1f ops/sec%n", label, r.ops(), r.failures(), r.throughputPerSec());
        if (!sorted.isEmpty()) {
            System.out.printf("  p50=%dms p90=%dms p99=%dms max=%dms%n",
                    percentile(sorted, 50), percentile(sorted, 90), percentile(sorted, 99), sorted.get(sorted.size() - 1));
        }
    }

    private static void printSummaryRow(String label, Result r) {
        List<Long> sorted = new ArrayList<>(r.latenciesMs());
        Collections.sort(sorted);
        long p50 = sorted.isEmpty() ? -1 : percentile(sorted, 50);
        long p90 = sorted.isEmpty() ? -1 : percentile(sorted, 90);
        long p99 = sorted.isEmpty() ? -1 : percentile(sorted, 99);
        long max = sorted.isEmpty() ? -1 : sorted.get(sorted.size() - 1);
        System.out.printf("%-42s %10d %10d %10d %10d %14.1f%n", label, p50, p90, p99, max, r.throughputPerSec());
    }

    private static long percentile(List<Long> sorted, int pct) {
        int idx = (int) Math.ceil(pct / 100.0 * sorted.size()) - 1;
        idx = Math.max(0, Math.min(sorted.size() - 1, idx));
        return sorted.get(idx);
    }

    private static void sleepQuiet(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    // ------------------------------------------------------------------
    // Cluster lifecycle (mirrors ChaosSmokeTest's approach: real processes, own port range)
    // ------------------------------------------------------------------

    private static void startCluster() throws IOException, InterruptedException {
        List<String> cmd = List.of(javaBin(), "-cp", "out", "com.chronos.control.ControlServer",
                "--controlPort=9020", "--nodeCount=" + NODE_COUNT, "--basePort=" + BASE_PORT,
                "--webDir=web", "--dataDir=data-bench", "--classpath=out");
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(Path.of("data-bench-control.log").toFile()));
        pb.redirectErrorStream(true);
        controlProcess = pb.start();
        Thread.sleep(1500);
    }

    private static String javaBin() {
        return Path.of(System.getProperty("java.home"), "bin", "java").toString();
    }

    private static void teardown() {
        if (controlProcess != null) {
            controlProcess.descendants().forEach(ProcessHandle::destroyForcibly);
            controlProcess.destroyForcibly();
        }
    }

    private static List<String> nodeIds() {
        List<String> ids = new ArrayList<>();
        for (int i = 1; i <= NODE_COUNT; i++) ids.add("node" + i);
        return ids;
    }

    private static String addrFor(String nodeId) {
        int idx = Integer.parseInt(nodeId.replace("node", "")) - 1;
        return nodeAddrs.get(idx);
    }

    private static String pickAFollower(String leaderId) {
        for (String id : nodeIds()) if (!id.equals(leaderId)) return id;
        throw new IllegalStateException("no follower found");
    }

    private static void killNode(String nodeId) {
        postJson(CONTROL + "/control/kill/" + nodeId, Map.of());
    }

    private static String waitForLeader(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            String l = findLeader();
            if (l != null) return l;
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
}
