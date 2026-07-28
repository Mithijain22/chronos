package com.chronos.raft;

import com.chronos.util.Json;
import java.util.LinkedHashMap;
import java.util.Map;

public record RequestVoteResponse(int term, boolean voteGranted) {
    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("term", term); m.put("voteGranted", voteGranted);
        return m;
    }
    public static RequestVoteResponse fromMap(Map<String, Object> m) {
        return new RequestVoteResponse(Json.asInt(m.get("term")), Json.asBool(m.get("voteGranted")));
    }
}
