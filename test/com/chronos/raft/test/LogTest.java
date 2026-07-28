package com.chronos.raft.test;

import com.chronos.raft.*;

import java.nio.file.Files;
import java.nio.file.Path;

import static com.chronos.raft.test.MiniTest.*;

public final class LogTest {

    public static void main(String[] args) throws Exception {
        System.out.println("Phase 1: Persistent log + metadata tests");

        test("append then read back", () -> {
            Path dir = Files.createTempDirectory("chronos-logtest");
            PersistentLog log = new PersistentLog(dir);
            long i1 = log.append(1, "cmd-a");
            long i2 = log.append(1, "cmd-b");
            assertEquals(1L, i1, "first index");
            assertEquals(2L, i2, "second index");
            assertEquals("cmd-a", log.get(1).orElseThrow().command(), "entry 1 content");
            assertEquals("cmd-b", log.get(2).orElseThrow().command(), "entry 2 content");
            assertEquals(2L, log.lastIndex(), "last index");
        });

        test("log survives process restart", () -> {
            Path dir = Files.createTempDirectory("chronos-logtest");
            PersistentLog log1 = new PersistentLog(dir);
            log1.append(1, "a");
            log1.append(1, "b");
            log1.append(2, "c");

            // Simulate restart: new PersistentLog instance over the same directory.
            PersistentLog log2 = new PersistentLog(dir);
            assertEquals(3L, log2.lastIndex(), "restart: last index preserved");
            assertEquals("a", log2.get(1).orElseThrow().command(), "restart: entry 1");
            assertEquals("c", log2.get(3).orElseThrow().command(), "restart: entry 3");
            assertEquals(2, log2.termAt(3), "restart: term at 3");
        });

        test("truncateFrom removes suffix and persists the removal", () -> {
            Path dir = Files.createTempDirectory("chronos-logtest");
            PersistentLog log1 = new PersistentLog(dir);
            log1.append(1, "a");
            log1.append(1, "b");
            log1.append(1, "c");
            log1.truncateFrom(2); // drop entries 2..end
            assertEquals(1L, log1.lastIndex(), "truncate: last index after truncate");

            PersistentLog log2 = new PersistentLog(dir); // reload from disk
            assertEquals(1L, log2.lastIndex(), "truncate: survives restart");
            assertEquals("a", log2.get(1).orElseThrow().command(), "truncate: entry 1 still there");
        });

        test("term/votedFor persist across restart", () -> {
            Path dir = Files.createTempDirectory("chronos-logtest");
            PersistentMeta m1 = new PersistentMeta(dir);
            m1.set(5, "node2");
            PersistentMeta m2 = new PersistentMeta(dir);
            assertEquals(5, m2.currentTerm(), "restart: term preserved");
            assertEquals("node2", m2.votedFor(), "restart: votedFor preserved");
        });

        test("fresh metadata starts at term 0, no vote", () -> {
            Path dir = Files.createTempDirectory("chronos-logtest");
            PersistentMeta m = new PersistentMeta(dir);
            assertEquals(0, m.currentTerm(), "fresh term");
            assertEquals(null, m.votedFor(), "fresh votedFor");
        });

        summaryAndMaybeExit("LogTest");
        if (anyFailures()) System.exit(1);
    }
}
