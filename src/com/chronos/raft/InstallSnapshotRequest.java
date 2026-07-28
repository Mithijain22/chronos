package com.chronos.raft;

import com.chronos.util.Json;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Sent by a leader to a follower whose nextIndex has fallen at or below the leader's own
 * compacted log base -- meaning the leader no longer has the raw entries that follower
 * needs and must instead send it the whole current state as of (lastIncludedIndex,
 * lastIncludedTerm). Unlike real production Raft implementations, this sends the entire
 * snapshot in one RPC rather than chunking it -- a reasonable simplification here since
 * job-scheduler state stays small, but it's a real limitation for very large state.
 */
public record InstallSnapshotRequest(int term, String leaderId, long lastIncludedIndex, int lastIncludedTerm, String data) {
    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("term", term);
        m.put("leaderId", leaderId);
        m.put("lastIncludedIndex", lastIncludedIndex);
        m.put("lastIncludedTerm", lastIncludedTerm);
        m.put("data", data);
        return m;
    }

    public static InstallSnapshotRequest fromMap(Map<String, Object> m) {
        return new InstallSnapshotRequest(
                Json.asInt(m.get("term")),
                Json.asString(m.get("leaderId")),
                Json.asLong(m.get("lastIncludedIndex")),
                Json.asInt(m.get("lastIncludedTerm")),
                Json.asString(m.get("data")));
    }
}
