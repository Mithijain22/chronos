package com.chronos.control;

import com.chronos.transport.HttpUtil;
import com.chronos.util.Json;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;

/**
 * Manages the real OS processes for a demo cluster: spawns each node (and worker) as a
 * genuine separate JVM process via ProcessBuilder, and exposes HTTP endpoints so the
 * dashboard's "kill" button can do a literal process kill -- this is what makes the
 * failure-injection demo honest rather than simulated.
 *
 * Network partitions are simulated at the application layer instead (RaftNode.setBlockedPeers,
 * called directly by the dashboard against each node's own /admin/partition endpoint) because
 * this sandbox has no iptables/Docker access to do it at the OS/network layer. See README.
 *
 * Usage: java -cp out com.chronos.control.ControlServer --controlPort=9000 --nodeCount=5 --basePort=8081 --webDir=web --dataDir=data
 */
public final class ControlServer {

    private record NodeSpec(String id, int port) {}

    private final Map<String, Process> processes = new ConcurrentHashMap<>();
    private final Map<String, List<String>> commands = new ConcurrentHashMap<>();
    private final List<NodeSpec> nodeSpecs;
    private final int controlPort;
    private final Path webDir;
    private final Path dataDir;
    private final String classpath;
    private final Map<String, String> allPeers;

    public ControlServer(int controlPort, int nodeCount, int basePort, Path webDir, Path dataDir, String classpath) {
        this.controlPort = controlPort;
        this.webDir = webDir;
        this.dataDir = dataDir;
        this.classpath = classpath;
        this.nodeSpecs = new ArrayList<>();
        this.allPeers = new LinkedHashMap<>();
        for (int i = 1; i <= nodeCount; i++) {
            String id = "node" + i;
            int port = basePort + i - 1;
            nodeSpecs.add(new NodeSpec(id, port));
            allPeers.put(id, "http://localhost:" + port);
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parseArgs(args);
        int controlPort = Integer.parseInt(opts.getOrDefault("controlPort", "9000"));
        int nodeCount = Integer.parseInt(opts.getOrDefault("nodeCount", "5"));
        int basePort = Integer.parseInt(opts.getOrDefault("basePort", "8081"));
        Path webDir = Path.of(opts.getOrDefault("webDir", "web"));
        Path dataDir = Path.of(opts.getOrDefault("dataDir", "data"));
        String classpath = opts.getOrDefault("classpath", "out");

        ControlServer cs = new ControlServer(controlPort, nodeCount, basePort, webDir, dataDir, classpath);
        cs.startAllNodes();
        cs.startHttp();
        System.out.println("Control server + dashboard: http://localhost:" + controlPort);
        Runtime.getRuntime().addShutdownHook(new Thread(cs::killAll));
        Thread.currentThread().join();
    }

    private String peerSpec() {
        StringBuilder sb = new StringBuilder();
        boolean first = true;
        for (var e : allPeers.entrySet()) {
            if (!first) sb.append(',');
            first = false;
            sb.append(e.getKey()).append('=').append(e.getValue());
        }
        return sb.toString();
    }

    public void startAllNodes() throws IOException {
        for (NodeSpec spec : nodeSpecs) {
            startNode(spec);
        }
    }

    private void startNode(NodeSpec spec) throws IOException {
        List<String> cmd = List.of(
                javaBin(), "-cp", classpath, "com.chronos.node.NodeMain",
                "--id=" + spec.id(),
                "--port=" + spec.port(),
                "--peers=" + peerSpec(),
                "--dataDir=" + dataDir.resolve(spec.id()),
                "--webDir=" + webDir
        );
        commands.put(spec.id(), cmd);
        launch(spec.id(), cmd);
    }

    private void launch(String id, List<String> cmd) throws IOException {
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile(id)));
        pb.redirectErrorStream(true);
        Process p = pb.start();
        processes.put(id, p);
    }

    private java.io.File logFile(String id) {
        try {
            Files.createDirectories(dataDir);
        } catch (IOException ignored) {}
        return dataDir.resolve(id + ".log").toFile();
    }

    private String javaBin() {
        return Path.of(System.getProperty("java.home"), "bin", "java").toString();
    }

    public void killAll() {
        for (Process p : processes.values()) p.destroyForcibly();
    }

    // ------------------------------------------------------------------
    // HTTP control API + dashboard static serving
    // ------------------------------------------------------------------

    private void startHttp() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(controlPort), 0);
        server.setExecutor(Executors.newCachedThreadPool());
        server.createContext("/control/nodes", this::handleList);
        server.createContext("/control/kill/", this::handleKill);
        server.createContext("/control/start/", this::handleStart);
        server.createContext("/", this::handleStatic);
        server.start();
    }

    private void handleList(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        List<Object> list = new ArrayList<>();
        for (NodeSpec s : nodeSpecs) {
            Process p = processes.get(s.id());
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", s.id());
            m.put("port", s.port());
            m.put("address", "http://localhost:" + s.port());
            m.put("processAlive", p != null && p.isAlive());
            list.add(m);
        }
        HttpUtil.sendJson(ex, 200, Map.of("nodes", list));
    }

    private void handleKill(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        String id = lastSegment(ex);
        Process p = processes.get(id);
        if (p != null) p.destroyForcibly();
        HttpUtil.sendJson(ex, 200, Map.of("ok", true, "id", id, "killed", p != null));
    }

    private void handleStart(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        String id = lastSegment(ex);
        try {
            Process existing = processes.get(id);
            if (existing != null && existing.isAlive()) {
                HttpUtil.sendJson(ex, 200, Map.of("ok", true, "id", id, "alreadyRunning", true));
                return;
            }
            List<String> cmd = commands.get(id);
            if (cmd == null) { HttpUtil.sendJson(ex, 404, Map.of("error", "unknown node " + id)); return; }
            launch(id, cmd); // relaunches the same JVM command; RaftNode reloads its persisted log+meta from disk
            HttpUtil.sendJson(ex, 200, Map.of("ok", true, "id", id, "restarted", true));
        } catch (Exception e) {
            HttpUtil.sendJson(ex, 500, Map.of("error", String.valueOf(e)));
        }
    }

    private String lastSegment(HttpExchange ex) {
        List<String> segs = HttpUtil.pathSegments(ex);
        return segs.get(segs.size() - 1);
    }

    private void handleStatic(HttpExchange ex) throws IOException {
        if (HttpUtil.handlePreflight(ex)) return;
        String path = ex.getRequestURI().getPath();
        if (path.equals("/")) path = "/dashboard.html";
        Path file = webDir.resolve(path.substring(1)).normalize();
        if (!file.startsWith(webDir) || !Files.exists(file) || Files.isDirectory(file)) {
            HttpUtil.sendText(ex, 404, "text/plain", "not found");
            return;
        }
        String contentType = path.endsWith(".css") ? "text/css" : path.endsWith(".js") ? "application/javascript" : "text/html";
        HttpUtil.sendBytes(ex, 200, contentType, Files.readAllBytes(file));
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
