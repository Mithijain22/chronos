package com.chronos.node;

import com.chronos.job.JobScheduler;
import com.chronos.job.JobStateMachine;
import com.chronos.raft.RaftNode;
import com.chronos.transport.HttpRpcTransport;

import java.nio.file.Path;
import java.util.*;

/**
 * Runs one Chronos cluster node as its own JVM process.
 *
 * Usage:
 *   java -cp out com.chronos.node.NodeMain \
 *       --id=node1 --port=8081 \
 *       --peers=node1=http://localhost:8081,node2=http://localhost:8082,node3=http://localhost:8083,node4=http://localhost:8084,node5=http://localhost:8085 \
 *       --dataDir=data/node1 --webDir=web
 *
 * `--peers` lists every node in the cluster including this one (self entry is used to
 * resolve leaderHint -> address for client redirects, and is excluded from the Raft
 * peer set automatically).
 */
public final class NodeMain {

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parseArgs(args);
        String id = require(opts, "id");
        int port = Integer.parseInt(require(opts, "port"));
        Map<String, String> allPeers = parsePeerList(require(opts, "peers")); // id -> http address, includes self
        Path dataDir = Path.of(opts.getOrDefault("dataDir", "data/" + id));
        Path webDir = Path.of(opts.getOrDefault("webDir", "web"));

        List<String> raftPeerIds = new ArrayList<>(allPeers.keySet());
        raftPeerIds.remove(id);

        HttpRpcTransport transport = new HttpRpcTransport(allPeers);
        JobStateMachine jobStateMachine = new JobStateMachine();
        RaftNode raftNode = new RaftNode(id, raftPeerIds, dataDir, transport, jobStateMachine);
        JobScheduler jobScheduler = new JobScheduler(raftNode, jobStateMachine);

        raftNode.addEventListener(e -> System.out.printf(
                "[%s] role=%s term=%d leader=%s logSize=%d commitIndex=%d%n",
                e.nodeId(), e.role(), e.term(), e.leaderId(), e.logSize(), e.commitIndex()));

        NodeServer server = new NodeServer(raftNode, jobScheduler, jobStateMachine, allPeers, port, webDir);
        server.start();

        raftNode.start();
        jobScheduler.start();

        System.out.println("Chronos node '" + id + "' listening on http://localhost:" + port
                + "  (data dir: " + dataDir.toAbsolutePath() + ")");
        System.out.println("Peers: " + raftPeerIds);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            jobScheduler.stop();
            raftNode.stop();
            server.stop();
        }));

        // Keep the process alive.
        Thread.currentThread().join();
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

    private static String require(Map<String, String> opts, String key) {
        String v = opts.get(key);
        if (v == null) throw new IllegalArgumentException("Missing required --" + key + " argument");
        return v;
    }

    /** Parses "id1=http://host:port,id2=http://host:port,..." */
    private static Map<String, String> parsePeerList(String spec) {
        Map<String, String> m = new LinkedHashMap<>();
        for (String pair : spec.split(",")) {
            int eq = pair.indexOf('=');
            if (eq < 0) throw new IllegalArgumentException("Bad peer spec: " + pair);
            m.put(pair.substring(0, eq).trim(), pair.substring(eq + 1).trim());
        }
        return m;
    }
}
