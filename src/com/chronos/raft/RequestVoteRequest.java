package com.chronos.raft;

import com.chronos.util.Json;
import java.util.LinkedHashMap;
import java.util.Map;

public record RequestVoteRequest(int term, String candidateId, long lastLogIndex, int lastLogTerm) {
    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("term", term); m.put("candidateId", candidateId);
        m.put("lastLogIndex", lastLogIndex); m.put("lastLogTerm", lastLogTerm);
        return m;
    }
    public static RequestVoteRequest fromMap(Map<String, Object> m) {
        return new RequestVoteRequest(Json.asInt(m.get("term")), Json.asString(m.get("candidateId")),
                Json.asLong(m.get("lastLogIndex")), Json.asInt(m.get("lastLogTerm")));
    }
}
