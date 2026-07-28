package com.chronos.node;

import com.chronos.job.*;
import com.chronos.raft.*;
import com.chronos.transport.HttpUtil;
import com.chronos.util.Json;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class NodeServer {

    private final RaftNode raftNode;
    private final JobScheduler jobScheduler;
    private final JobStateMachine jobStateMachine;
    private final Map<String, String> peerHttpAddresses; // includes self, for leader-hint resolution
    private final int port;
    private final Path webDir;
    private HttpServer server;

    public NodeServer(RaftNode raftNode, JobScheduler jobScheduler, JobStateMachine jobStateMachine,
                       Map<String, String> peerHttpAddresses, int port, Path webDir) {
        this.raftNode = raftNode;
        this.jobScheduler = jobScheduler;
        this.jobStateMachine = jobStateMachine;
        this.peerHttpAddresses = peerHttpAddresses;
        this.port = port;
        this.webDir = webDir;
    }

    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(Executors.newCachedThreadPool());

        server.createContext("/raft/requestVote", this::handleRequestVote);
        server.createContext("/raft/appendEntries", this::handleAppendEntries);
        server.createContext("/raft/installSnapshot", this::handleInstallSnapshot);

        server.createContext("/status", this::handleStatus);
        server.createContext("/jobs", this::handleJobsRoot);      // GET list, POST submit, and /jobs/{id}/(start|complete|fail)
        server.createContext("/workers", this::handleWorkers);    // /workers/register, /workers/heartbeat, /workers/assigned, /workers/status
        server.createContext("/admin/partition", this::handlePartition);
        server.createContext("/admin/heal", this::handleHeal);
        server.createContext("/", this::handleStatic);

        server.start();
    }

    public void stop() { if (server != null) server.stop(0); }

    // ------------------------------------------------------------------
    // Raft RPC endpoints
    // ------------------------------------------------------------------

    private void handleRequestVote(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        try {
            RequestVoteRequest req = RequestVoteRequest.fromMap(HttpUtil.readJsonBody(ex));
            RequestVoteResponse resp = raftNode.handleRequestVote(req).get(4, TimeUnit.SECONDS);
            HttpUtil.sendJson(ex, 200, resp.toMap());
        } catch (Exception e) {
            HttpUtil.sendJson(ex, 500, Map.of("error", String.valueOf(e)));
        }
    }

    private void handleAppendEntries(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        try {
            AppendEntriesRequest req = AppendEntriesRequest.fromMap(HttpUtil.readJsonBody(ex));
            AppendEntriesResponse resp = raftNode.handleAppendEntries(req).get(4, TimeUnit.SECONDS);
            HttpUtil.sendJson(ex, 200, resp.toMap());
        } catch (Exception e) {
            HttpUtil.sendJson(ex, 500, Map.of("error", String.valueOf(e)));
        }
    }

    private void handleInstallSnapshot(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        try {
            InstallSnapshotRequest req = InstallSnapshotRequest.fromMap(HttpUtil.readJsonBody(ex));
            // Longer local wait budget than the other two RPCs: this does a full state-machine
            // restore plus a log rewrite (fsync) on receipt, matching the longer timeout the
            // sending side (HttpRpcTransport) already allows for this RPC.
            InstallSnapshotResponse resp = raftNode.handleInstallSnapshot(req).get(8, TimeUnit.SECONDS);
            HttpUtil.sendJson(ex, 200, resp.toMap());
        } catch (Exception e) {
            HttpUtil.sendJson(ex, 500, Map.of("error", String.valueOf(e)));
        }
    }

    // ------------------------------------------------------------------
    // Status (dashboard feed)
    // ------------------------------------------------------------------

    private void handleStatus(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", raftNode.id());
        m.put("role", raftNode.role().name());
        m.put("term", raftNode.currentTerm());
        m.put("leaderId", raftNode.currentLeaderId());
        m.put("logSize", raftNode.lastLogIndex());
        m.put("commitIndex", raftNode.commitIndex());
        m.put("lastApplied", raftNode.lastApplied());
        m.put("snapshotIndex", raftNode.snapshotBaseIndex());
        m.put("blockedPeers", List.copyOf(raftNode.getBlockedPeers()));
        m.put("port", port);
        List<Object> entries = new ArrayList<>();
        for (LogEntry e : raftNode.recentEntries(30)) entries.add(e.toMap());
        m.put("recentEntries", entries);
        Map<String, Object> jobCounts = new LinkedHashMap<>();
        for (JobState s : JobState.values()) jobCounts.put(s.name(), jobStateMachine.withState(s).size());
        m.put("jobCounts", jobCounts);
        m.put("workers", jobScheduler.workerStatus());
        HttpUtil.sendJson(ex, 200, m);
    }

    // ------------------------------------------------------------------
    // Job API
    // ------------------------------------------------------------------

    private void handleJobsRoot(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        List<String> segs = HttpUtil.pathSegments(ex); // ["jobs"] or ["jobs", id] or ["jobs", id, "start"|"complete"|"fail"]
        String method = ex.getRequestMethod();
        try {
            if (segs.size() == 1 && method.equals("GET")) {
                List<Object> jobs = new ArrayList<>();
                for (Job j : jobStateMachine.all()) jobs.add(j.toMap());
                HttpUtil.sendJson(ex, 200, Map.of("jobs", jobs));
                return;
            }
            if (segs.size() == 1 && method.equals("POST")) {
                Map<String, Object> body = HttpUtil.readJsonBody(ex);
                String payload = Json.asString(body.get("payload"));
                JobScheduler.SubmitJobResult r = jobScheduler.submitJobWithId(payload).get(6, TimeUnit.SECONDS);
                if (!r.accepted()) {
                    HttpUtil.sendJson(ex, 409, redirectBody(r.leaderHint()));
                    return;
                }
                boolean committed = raftNode.awaitCommit(r.index(), 7000);
                HttpUtil.sendJson(ex, committed ? 201 : 202, Map.of("jobId", r.jobId(), "committed", committed));
                return;
            }
            if (segs.size() == 3 && segs.get(0).equals("jobs") && method.equals("POST")) {
                String jobId = segs.get(1);
                String action = segs.get(2);
                Map<String, Object> body = HttpUtil.readJsonBody(ex);
                String workerId = Json.asString(body.get("workerId"));
                long version = Json.asLong(body.get("version"));
                RaftNode.SubmitResult r = switch (action) {
                    case "start" -> jobScheduler.reportStart(jobId, workerId, version).get(6, TimeUnit.SECONDS);
                    case "complete" -> jobScheduler.reportComplete(jobId, workerId, version, Json.asString(body.get("result"))).get(6, TimeUnit.SECONDS);
                    case "fail" -> jobScheduler.reportFail(jobId, workerId, version, Json.asString(body.get("error"))).get(6, TimeUnit.SECONDS);
                    default -> null;
                };
                if (r == null) { HttpUtil.sendJson(ex, 404, Map.of("error", "unknown action")); return; }
                if (!r.accepted()) { HttpUtil.sendJson(ex, 409, redirectBody(r.leaderHint())); return; }
                HttpUtil.sendJson(ex, 200, Map.of("accepted", true));
                return;
            }
            HttpUtil.sendJson(ex, 404, Map.of("error", "not found"));
        } catch (Exception e) {
            HttpUtil.sendJson(ex, 500, Map.of("error", String.valueOf(e)));
        }
    }

    private Map<String, Object> redirectBody(String leaderHint) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("accepted", false);
        m.put("leaderHint", leaderHint);
        m.put("leaderAddress", leaderHint == null ? null : peerHttpAddresses.get(leaderHint));
        return m;
    }

    // ------------------------------------------------------------------
    // Worker API
    // ------------------------------------------------------------------

    private void handleWorkers(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        List<String> segs = HttpUtil.pathSegments(ex); // ["workers", "register"|"heartbeat"|"assigned"|"status"]
        try {
            if (segs.size() < 2) { HttpUtil.sendJson(ex, 404, Map.of("error", "not found")); return; }
            String sub = segs.get(1);
            switch (sub) {
                case "register" -> {
                    Map<String, Object> body = HttpUtil.readJsonBody(ex);
                    String workerId = Json.asString(body.get("workerId"));
                    jobScheduler.registerWorker(workerId);
                    HttpUtil.sendJson(ex, 200, Map.of("ok", true));
                }
                case "heartbeat" -> {
                    Map<String, Object> body = HttpUtil.readJsonBody(ex);
                    String workerId = Json.asString(body.get("workerId"));
                    jobScheduler.heartbeat(workerId);
                    HttpUtil.sendJson(ex, 200, Map.of("ok", true));
                }
                case "assigned" -> {
                    String workerId = HttpUtil.queryParams(ex).get("workerId");
                    List<Object> jobs = new ArrayList<>();
                    for (Job j : jobScheduler.jobsAssignedTo(workerId)) jobs.add(j.toMap());
                    HttpUtil.sendJson(ex, 200, Map.of("jobs", jobs));
                }
                case "status" -> HttpUtil.sendJson(ex, 200, jobScheduler.workerStatus());
                default -> HttpUtil.sendJson(ex, 404, Map.of("error", "not found"));
            }
        } catch (Exception e) {
            HttpUtil.sendJson(ex, 500, Map.of("error", String.valueOf(e)));
        }
    }

    // ------------------------------------------------------------------
    // Chaos / admin: application-level network partition simulation.
    // (No Docker/iptables access in this environment -- see README limitations.)
    // ------------------------------------------------------------------

    private void handlePartition(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        try {
            Map<String, Object> body = HttpUtil.readJsonBody(ex);
            @SuppressWarnings("unchecked")
            List<Object> blocked = (List<Object>) body.getOrDefault("blockedPeers", List.of());
            Set<String> set = new HashSet<>();
            for (Object o : blocked) set.add(Json.asString(o));
            raftNode.setBlockedPeers(set);
            HttpUtil.sendJson(ex, 200, Map.of("ok", true, "blockedPeers", List.copyOf(set)));
        } catch (Exception e) {
            HttpUtil.sendJson(ex, 500, Map.of("error", String.valueOf(e)));
        }
    }

    private void handleHeal(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        raftNode.setBlockedPeers(Set.of());
        HttpUtil.sendJson(ex, 200, Map.of("ok", true));
    }

    // ------------------------------------------------------------------
    // Static file serving for the dashboard
    // ------------------------------------------------------------------

    private void handleStatic(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        String path = ex.getRequestURI().getPath();
        if (path.equals("/")) path = "/dashboard.html";
        Path file = webDir.resolve(path.substring(1)).normalize();
        if (!file.startsWith(webDir) || !Files.exists(file) || Files.isDirectory(file)) {
            HttpUtil.sendText(ex, 404, "text/plain", "not found");
            return;
        }
        String contentType = guessContentType(file.toString());
        HttpUtil.sendBytes(ex, 200, contentType, Files.readAllBytes(file));
    }

    private String guessContentType(String name) {
        if (name.endsWith(".html")) return "text/html";
        if (name.endsWith(".js")) return "application/javascript";
        if (name.endsWith(".css")) return "text/css";
        if (name.endsWith(".json")) return "application/json";
        return "application/octet-stream";
    }
}
