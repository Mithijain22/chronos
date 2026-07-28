package com.chronos.raft.test;

import java.util.ArrayList;
import java.util.List;

/**
 * A tiny assertion-based test runner. We don't have Maven Central access in this
 * environment to pull in JUnit, so this plays the same role: register test methods,
 * run them, print pass/fail, exit non-zero on any failure (so it's CI-friendly).
 */
public final class MiniTest {

    public interface TestCase { void run() throws Exception; }

    private static final List<String> failures = new ArrayList<>();
    private static int passed = 0;
    private static int total = 0;

    public static void test(String name, TestCase t) {
        total++;
        try {
            t.run();
            passed++;
            System.out.println("  [PASS] " + name);
        } catch (AssertionError | Exception e) {
            failures.add(name + ": " + e);
            System.out.println("  [FAIL] " + name + " -- " + e);
        }
    }

    public static void assertTrue(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    public static void assertEquals(Object expected, Object actual, String msg) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(msg + " -- expected <" + expected + "> but got <" + actual + ">");
        }
    }

    public static void summaryAndMaybeExit(String suiteName) {
        System.out.println();
        System.out.println("== " + suiteName + ": " + passed + "/" + total + " passed ==");
        if (!failures.isEmpty()) {
            System.out.println("Failures:");
            for (String f : failures) System.out.println("  - " + f);
        }
    }

    public static boolean anyFailures() { return !failures.isEmpty(); }
}
