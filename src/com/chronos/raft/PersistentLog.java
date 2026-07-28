package com.chronos.raft;

import com.chronos.util.Json;
import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Append-only, indexed, persistent Raft log.
 *
 * On-disk format: one JSON object per line in <dir>/log.dat, in index order. If the log
 * has ever been compacted (see compact()/resetToSnapshot()), the FIRST line is a special
 * "base" marker recording (baseIndex, baseTerm) -- the index/term of the last entry that
 * was folded into a snapshot and is no longer stored here. Every real entry after that
 * line has index = baseIndex + its position + 1. A fresh, never-compacted log has
 * baseIndex 0 and no base marker line at all, which is why every index arithmetic method
 * below still works correctly for the common case.
 *
 * Truncation (needed for conflict resolution when a follower's log diverges from the
 * leader) and compaction (dropping a prefix once a snapshot covers it) both rewrite the
 * file rather than doing an in-place edit, and fsync before returning, so a crash
 * mid-rewrite can't leave the log in a torn state -- we always fully rewrite to a temp
 * file and atomically rename.
 */
public final class PersistentLog {

    private final Path dir;
    private final Path logFile;
    private final List<LogEntry> entries = new ArrayList<>(); // entries.get(i) has index == baseIndex + i + 1
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private long baseIndex = 0; // index of the last entry folded into the most recent snapshot (0 = never compacted)
    private int baseTerm = 0;   // term of that entry

    public PersistentLog(Path dir) {
        this.dir = dir;
        this.logFile = dir.resolve("log.dat");
        try {
            Files.createDirectories(dir);
            if (Files.exists(logFile)) {
                load();
            } else {
                Files.createFile(logFile);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to init persistent log at " + dir, e);
        }
    }

    private void load() throws IOException {
        List<String> lines = Files.readAllLines(logFile, StandardCharsets.UTF_8);
        for (String line : lines) {
            if (line.isBlank()) continue;
            Map<String, Object> m = Json.parseObject(line);
            if (Boolean.TRUE.equals(m.get("base"))) {
                baseIndex = Json.asLong(m.get("index"));
                baseTerm = Json.asInt(m.get("term"));
                continue;
            }
            entries.add(LogEntry.fromMap(m));
        }
    }

    /** Appends a single entry, fsyncs, and returns its assigned index. Caller supplies term. */
    public long append(int term, String command) {
        lock.writeLock().lock();
        try {
            long index = baseIndex + entries.size() + 1L;
            LogEntry e = new LogEntry(index, term, command);
            entries.add(e);
            appendLine(Json.write(e.toMap()));
            return index;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Used by followers to store entries replicated from the leader, at explicit indices. */
    public void appendAt(LogEntry entry) {
        lock.writeLock().lock();
        try {
            long expected = baseIndex + entries.size() + 1L;
            if (entry.index() != expected) {
                throw new IllegalStateException("Non-contiguous append: expected index " + expected + " got " + entry.index());
            }
            entries.add(entry);
            appendLine(Json.write(entry.toMap()));
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void appendLine(String json) {
        try (FileChannel ch = FileChannel.open(logFile, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            bos.write(json.getBytes(StandardCharsets.UTF_8));
            bos.write('\n');
            ch.write(java.nio.ByteBuffer.wrap(bos.toByteArray()));
            ch.force(true); // fsync -- this is the durability guarantee
        } catch (IOException e) {
            throw new RuntimeException("Failed to persist log entry", e);
        }
    }

    /** Truncate the log so that only entries with index < fromIndex remain (i.e. drop fromIndex..end). */
    public void truncateFrom(long fromIndex) {
        lock.writeLock().lock();
        try {
            if (fromIndex > baseIndex + entries.size()) return;
            if (fromIndex <= baseIndex) {
                // We only ever truncate a divergent UNCOMMITTED suffix, and anything at or before
                // baseIndex is by definition already committed and folded into a snapshot -- a
                // correct leader/follower should never ask to truncate that far back.
                throw new IllegalStateException("Refusing to truncate at/before compacted base index " + baseIndex);
            }
            int keepCount = (int) (fromIndex - baseIndex - 1);
            List<LogEntry> kept = new ArrayList<>(entries.subList(0, keepCount));
            entries.clear();
            entries.addAll(kept);
            rewriteFile();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Drops all entries with index <= uptoIndexInclusive, advancing the log's base. Callers
     * (RaftNode) must guarantee uptoIndexInclusive has already been applied to the state
     * machine and captured in a snapshot -- that's what makes discarding the raw entries safe.
     * This is what keeps the log from growing without bound.
     */
    public void compact(long uptoIndexInclusive, int uptoIndexTerm) {
        lock.writeLock().lock();
        try {
            if (uptoIndexInclusive <= baseIndex) return; // already compacted at least this far
            if (uptoIndexInclusive > baseIndex + entries.size()) {
                throw new IllegalStateException("Cannot compact beyond entries this log actually holds");
            }
            int dropCount = (int) (uptoIndexInclusive - baseIndex);
            List<LogEntry> kept = new ArrayList<>(entries.subList(dropCount, entries.size()));
            entries.clear();
            entries.addAll(kept);
            baseIndex = uptoIndexInclusive;
            baseTerm = uptoIndexTerm;
            rewriteFile();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Wipes the log entirely and jumps straight to a snapshot boundary. Used when installing
     * a snapshot received from the leader: unlike compact() (which trims a prefix this log
     * already agrees with), a follower receiving InstallSnapshot may have a log that's
     * missing entries the leader compacted away, or even a divergent one -- either way, once
     * we accept the leader's snapshot as truth up to lastIncludedIndex, anything we had is
     * superseded and discarded.
     */
    public void resetToSnapshot(long lastIncludedIndex, int lastIncludedTerm) {
        lock.writeLock().lock();
        try {
            entries.clear();
            baseIndex = lastIncludedIndex;
            baseTerm = lastIncludedTerm;
            rewriteFile();
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void rewriteFile() {
        try {
            Path tmp = dir.resolve("log.dat.tmp");
            try (BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)) {
                if (baseIndex > 0) {
                    Map<String, Object> baseLine = new LinkedHashMap<>();
                    baseLine.put("base", true);
                    baseLine.put("index", baseIndex);
                    baseLine.put("term", baseTerm);
                    w.write(Json.write(baseLine));
                    w.write("\n");
                }
                for (LogEntry e : entries) {
                    w.write(Json.write(e.toMap()));
                    w.write("\n");
                }
                w.flush();
            }
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ch.force(true);
            }
            Files.move(tmp, logFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new RuntimeException("Failed to rewrite log file", e);
        }
    }

    public Optional<LogEntry> get(long index) {
        lock.readLock().lock();
        try {
            if (index <= baseIndex || index > baseIndex + entries.size()) return Optional.empty();
            return Optional.of(entries.get((int) (index - baseIndex - 1)));
        } finally {
            lock.readLock().unlock();
        }
    }

    public long lastIndex() {
        lock.readLock().lock();
        try {
            return baseIndex + entries.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    public int lastTerm() {
        lock.readLock().lock();
        try {
            return entries.isEmpty() ? baseTerm : entries.get(entries.size() - 1).term();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Returns the term at `index`, or -1 if that index is neither in this log nor exactly
     * at the base (i.e. it was compacted away and the caller -- RaftNode's replication
     * logic -- needs to fall back to InstallSnapshot instead of AppendEntries).
     */
    public int termAt(long index) {
        if (index == 0) return 0;
        if (index == baseIndex) return baseTerm;
        if (index < baseIndex) return -1; // compacted away
        return get(index).map(LogEntry::term).orElse(-1);
    }

    public List<LogEntry> entriesFrom(long fromIndex) {
        lock.readLock().lock();
        try {
            long effectiveFrom = Math.max(fromIndex, baseIndex + 1);
            if (effectiveFrom > baseIndex + entries.size()) return List.of();
            int startOffset = (int) (effectiveFrom - baseIndex - 1);
            return new ArrayList<>(entries.subList(startOffset, entries.size()));
        } finally {
            lock.readLock().unlock();
        }
    }

    public int size() {
        lock.readLock().lock();
        try { return entries.size(); } finally { lock.readLock().unlock(); }
    }

    /** Index of the last entry folded into the most recent snapshot (0 if never compacted). */
    public long baseIndex() {
        lock.readLock().lock();
        try { return baseIndex; } finally { lock.readLock().unlock(); }
    }

    /** Term of the entry at baseIndex(). */
    public int baseTerm() {
        lock.readLock().lock();
        try { return baseTerm; } finally { lock.readLock().unlock(); }
    }
}
