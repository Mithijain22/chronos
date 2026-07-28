package com.chronos.raft;

import com.chronos.util.Json;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Durable storage for the most recent Raft snapshot: the state-machine-serialized data
 * plus the (lastIncludedIndex, lastIncludedTerm) it covers. Written atomically (temp
 * file + fsync + rename), same pattern as PersistentMeta/PersistentLog. A node consults
 * this on startup (to restore state without needing the full log history) and a leader
 * consults it when a follower has fallen behind the leader's own compacted log base and
 * needs an InstallSnapshot RPC instead of AppendEntries.
 */
public final class PersistentSnapshot {

    public record SnapshotRecord(long lastIncludedIndex, int lastIncludedTerm, String stateData) {}

    private final Path dir;
    private final Path file;

    public PersistentSnapshot(Path dir) {
        this.dir = dir;
        this.file = dir.resolve("snapshot.dat");
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new RuntimeException("Failed to init snapshot storage at " + dir, e);
        }
    }

    public synchronized void save(long lastIncludedIndex, int lastIncludedTerm, String stateData) {
        try {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("lastIncludedIndex", lastIncludedIndex);
            m.put("lastIncludedTerm", lastIncludedTerm);
            m.put("stateData", stateData);
            Path tmp = dir.resolve("snapshot.dat.tmp");
            Files.writeString(tmp, Json.write(m), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ch.force(true);
            }
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new RuntimeException("Failed to persist snapshot", e);
        }
    }

    public synchronized Optional<SnapshotRecord> load() {
        try {
            if (!Files.exists(file)) return Optional.empty();
            String content = Files.readString(file, StandardCharsets.UTF_8);
            if (content.isBlank()) return Optional.empty();
            Map<String, Object> m = Json.parseObject(content);
            return Optional.of(new SnapshotRecord(
                    Json.asLong(m.get("lastIncludedIndex")),
                    Json.asInt(m.get("lastIncludedTerm")),
                    Json.asString(m.get("stateData"))));
        } catch (IOException e) {
            throw new RuntimeException("Failed to load snapshot", e);
        }
    }
}
