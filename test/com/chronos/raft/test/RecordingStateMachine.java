package com.chronos.raft.test;

import com.chronos.raft.LogEntry;
import com.chronos.raft.StateMachine;
import com.chronos.util.Json;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Records every entry applied by a node's state machine, for test assertions.
 *
 * snapshot()/restoreFromSnapshot() capture just the command strings applied so far (not
 * their original index/term -- a real snapshot only needs to represent current STATE,
 * which for this test spy we're treating as "the sequence of commands seen"). Restored
 * entries get synthetic index/term of -1 since that information isn't meaningful to
 * reconstruct from a snapshot; tests that need this spy to prove a restore happened
 * check the command strings, not the index/term.
 */
public final class RecordingStateMachine implements StateMachine {
    public final List<LogEntry> applied = new CopyOnWriteArrayList<>();

    @Override
    public void apply(LogEntry entry) { applied.add(entry); }

    @Override
    public String snapshot() {
        List<Object> commands = new ArrayList<>();
        for (LogEntry e : applied) commands.add(e.command());
        return Json.write(commands);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void restoreFromSnapshot(String snapshotData) {
        applied.clear();
        if (snapshotData == null || snapshotData.isBlank()) return;
        List<Object> raw = (List<Object>) Json.parse(snapshotData);
        for (Object o : raw) applied.add(new LogEntry(-1, -1, (String) o));
    }
}
