package com.chronos.raft;

import com.chronos.util.Json;
import java.util.LinkedHashMap;
import java.util.Map;

public record InstallSnapshotResponse(int term) {
    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("term", term);
        return m;
    }

    public static InstallSnapshotResponse fromMap(Map<String, Object> m) {
        return new InstallSnapshotResponse(Json.asInt(m.get("term")));
    }
}
