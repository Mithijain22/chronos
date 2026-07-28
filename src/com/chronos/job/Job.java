package com.chronos.job;

import com.chronos.util.Json;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A job's replicated state. `version` is the fencing token: it is bumped on every
 * (re)assignment. A worker must echo back the version it was given when reporting
 * start/completion/failure; the state machine silently ignores reports carrying a
 * stale version, which is what makes reassignment-during-a-race safe (see JobStateMachine).
 */
public record Job(String id, String payload, JobState state, String assignedWorker, long version,
                   String result, String error, long createdAt, long updatedAt) {

    public Job withState(JobState s, long updatedAt) {
        return new Job(id, payload, s, assignedWorker, version, result, error, createdAt, updatedAt);
    }

    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("payload", payload);
        m.put("state", state.name());
        m.put("assignedWorker", assignedWorker);
        m.put("version", version);
        m.put("result", result);
        m.put("error", error);
        m.put("createdAt", createdAt);
        m.put("updatedAt", updatedAt);
        return m;
    }

    public static Job fromMap(Map<String, Object> m) {
        return new Job(
                Json.asString(m.get("id")),
                Json.asString(m.get("payload")),
                JobState.valueOf(Json.asString(m.get("state"))),
                Json.asString(m.get("assignedWorker")),
                Json.asLong(m.get("version")),
                Json.asString(m.get("result")),
                Json.asString(m.get("error")),
                Json.asLong(m.get("createdAt")),
                Json.asLong(m.get("updatedAt")));
    }
}
