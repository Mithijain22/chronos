package com.chronos.job;

import com.chronos.util.Json;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Encodes/decodes the small set of commands the job layer submits to the Raft log.
 * Raft itself only ever sees these as opaque strings (see StateMachine seam) --
 * this class is the only place that knows the job-command wire format.
 */
public final class JobCommand {
    public static final String SUBMIT = "SUBMIT";
    public static final String ASSIGN = "ASSIGN";     // also used for reassignment; version is bumped by caller
    public static final String START = "START";
    public static final String COMPLETE = "COMPLETE";
    public static final String FAIL = "FAIL";

    private JobCommand() {}

    public static String submit(String jobId, String payload, long now) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", SUBMIT);
        m.put("jobId", jobId);
        m.put("payload", payload);
        m.put("ts", now);
        return Json.write(m);
    }

    public static String assign(String jobId, String workerId, long version, long now) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", ASSIGN);
        m.put("jobId", jobId);
        m.put("workerId", workerId);
        m.put("version", version);
        m.put("ts", now);
        return Json.write(m);
    }

    public static String start(String jobId, String workerId, long version, long now) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", START);
        m.put("jobId", jobId);
        m.put("workerId", workerId);
        m.put("version", version);
        m.put("ts", now);
        return Json.write(m);
    }

    public static String complete(String jobId, String workerId, long version, String result, long now) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", COMPLETE);
        m.put("jobId", jobId);
        m.put("workerId", workerId);
        m.put("version", version);
        m.put("result", result);
        m.put("ts", now);
        return Json.write(m);
    }

    public static String fail(String jobId, String workerId, long version, String error, long now) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", FAIL);
        m.put("jobId", jobId);
        m.put("workerId", workerId);
        m.put("version", version);
        m.put("error", error);
        m.put("ts", now);
        return Json.write(m);
    }

    public static Map<String, Object> parse(String command) {
        return Json.parseObject(command);
    }
}
