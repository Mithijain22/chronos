package com.chronos.raft;

import com.chronos.util.Json;
import java.util.LinkedHashMap;
import java.util.Map;

/** A single entry in the replicated log. Raft core has zero knowledge of what "command" means. */
public record LogEntry(long index, int term, String command) {

    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("index", index);
        m.put("term", term);
        m.put("command", command);
        return m;
    }

    public static LogEntry fromMap(Map<String, Object> m) {
        return new LogEntry(Json.asLong(m.get("index")), Json.asInt(m.get("term")), Json.asString(m.get("command")));
    }
}
