package io.transductive.lakecursor;

import java.util.TreeMap;

// An acknowledgement can arrive after more snapshots have been processed.
final class CheckpointBarriers {
    private final TreeMap<Long, String> pending = new TreeMap<>();
    private String lastReported;

    void capture(long id, String revision) {
        pending.put(id, revision);
    }

    void abort(long id) {
        pending.remove(id);
    }

    String complete(long id) {
        String captured = pending.get(id);
        pending.headMap(id, true).clear();
        if (captured == null || captured.equals(lastReported)) return null;
        lastReported = captured;
        return captured;
    }
}
