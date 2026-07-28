package com.chronos.raft;

import com.chronos.util.Json;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Durable currentTerm/votedFor -- required so a restarted node can never accidentally
 * vote twice in the same term or forget which term it's in.
 * Written atomically: write to a temp file, fsync, atomic rename over the real file.
 */
public final class PersistentMeta {

    private final Path dir;
    private final Path file;
    private volatile int currentTerm = 0;
    private volatile String votedFor = null; // nullable

    public PersistentMeta(Path dir) {
        this.dir = dir;
        this.file = dir.resolve("meta.dat");
        try {
            Files.createDirectories(dir);
            if (Files.exists(file)) {
                String content = Files.readString(file, StandardCharsets.UTF_8);
                if (!content.isBlank()) {
                    Map<String, Object> m = Json.parseObject(content);
                    currentTerm = Json.asInt(m.get("currentTerm"));
                    votedFor = Json.asString(m.get("votedFor"));
                }
            } else {
                persist();
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to init persistent metadata at " + dir, e);
        }
    }

    public synchronized int currentTerm() { return currentTerm; }
    public synchronized String votedFor() { return votedFor; }

    public synchronized void set(int term, String votedFor) {
        this.currentTerm = term;
        this.votedFor = votedFor;
        persist();
    }

    private void persist() {
        try {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("currentTerm", currentTerm);
            m.put("votedFor", votedFor);
            Path tmp = dir.resolve("meta.dat.tmp");
            Files.writeString(tmp, Json.write(m), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ch.force(true);
            }
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new RuntimeException("Failed to persist metadata", e);
        }
    }
}
