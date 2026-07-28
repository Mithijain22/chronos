package com.chronos.raft;

import com.chronos.util.Json;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public record AppendEntriesRequest(int term, String leaderId, long prevLogIndex, int prevLogTerm,
                                    List<LogEntry> entries, long leaderCommit) {
    @SuppressWarnings("unchecked")
    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("term", term); m.put("leaderId", leaderId);
        m.put("prevLogIndex", prevLogIndex); m.put("prevLogTerm", prevLogTerm);
        List<Object> entryMaps = new ArrayList<>();
        for (LogEntry e : entries) entryMaps.add(e.toMap());
        m.put("entries", entryMaps);
        m.put("leaderCommit", leaderCommit);
        return m;
    }
    @SuppressWarnings("unchecked")
    public static AppendEntriesRequest fromMap(Map<String, Object> m) {
        List<Object> rawEntries = (List<Object>) m.getOrDefault("entries", List.of());
        List<LogEntry> entries = new ArrayList<>();
        for (Object o : rawEntries) entries.add(LogEntry.fromMap((Map<String, Object>) o));
        return new AppendEntriesRequest(Json.asInt(m.get("term")), Json.asString(m.get("leaderId")),
                Json.asLong(m.get("prevLogIndex")), Json.asInt(m.get("prevLogTerm")),
                entries, Json.asLong(m.get("leaderCommit")));
    }
}
