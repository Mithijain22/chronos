package com.chronos.raft;

import com.chronos.util.Json;
import java.util.LinkedHashMap;
import java.util.Map;

public record AppendEntriesResponse(int term, boolean success, long matchIndex, String followerId) {
    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("term", term); m.put("success", success); m.put("matchIndex", matchIndex);
        m.put("followerId", followerId);
        return m;
    }
    public static AppendEntriesResponse fromMap(Map<String, Object> m) {
        return new AppendEntriesResponse(Json.asInt(m.get("term")), Json.asBool(m.get("success")),
                Json.asLong(m.get("matchIndex")), Json.asString(m.get("followerId")));
    }
}
