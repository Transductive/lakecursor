package io.transductive.lakecursor;

import java.util.ArrayDeque;
import java.util.BitSet;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;

/** Coordinator thread only. File ranges identify work within a plan. Workers own it temporarily. */
final class SplitTracker {
    record Worker(int subtask, String current, int split, String last_finished, int last_split,
                  long completed) {}
    record Progress(String revision, int total, int finished, List<Worker> workers)
            implements ReaderReport.SplitDetail {
        Progress {
            workers = List.copyOf(workers);
        }

        @Override public Map<String, Object> fields(boolean includeWorkers) {
            var positions = includeWorkers ? workers.stream().map(w -> Map.of(
                    "subtask", w.subtask(), "current", w.current(), "split", w.split(),
                    "last_finished", w.last_finished(), "last_split", w.last_split(),
                    "completed", w.completed())).toList() : List.of();
            return Map.of("revision", revision, "total", total, "finished", finished, "workers", positions);
        }
    }

    private static final class Plan {
        final String revision;
        final int total;
        int finished;

        Plan(String revision, int total) {
            this.revision = revision;
            this.total = total;
        }
    }

    private static final class Split {
        final Plan plan;
        final int number;
        Reader owner;

        Split(Plan plan, int number) {
            this.plan = plan;
            this.number = number;
        }
    }

    private static final class Reader {
        final int subtask;
        final ArrayDeque<Split> assigned = new ArrayDeque<>();
        long completed;
        String last = "";
        int lastSplit;

        Reader(int subtask) { this.subtask = subtask; }

        Worker summary() {
            Split current = assigned.peekFirst();
            return new Worker(subtask, current == null ? "" : current.plan.revision,
                    current == null ? 0 : current.number, last, lastSplit, completed);
        }
    }

    // Native restore gives the coordinator only its own outstanding work. Flink can also
    // restore several splits straight onto each reader, without notifying the enumerator.
    private final BitSet recovering = new BitSet();
    private final Map<String, Integer> inherited = new HashMap<>();
    private final ArrayDeque<Plan> plans = new ArrayDeque<>();
    private final Map<String, Split> pending = new HashMap<>();
    private final TreeMap<Integer, Reader> workers = new TreeMap<>();
    private final Consumer<Progress> completed;
    private String processed;
    private boolean changed;

    SplitTracker(Consumer<Progress> completed) {
        this.completed = completed;
    }

    void beginRestore(int parallelism, Collection<String> unassigned) {
        recovering.set(0, parallelism);
        for (String id : unassigned) inherited.put(id, -1);
    }

    // Iceberg sends an empty initial request only if the reader restored no work.
    // Otherwise its FIFO split queue drains restored work ahead of new assignments.
    // Wait for a known assignment to finish, even after a rescale onto fewer readers.
    void request(int worker, Collection<String> finished) {
        if (finished.isEmpty() && recovering.get(worker)) {
            recovering.clear(worker);
            advance();
        }
        for (String id : finished) acknowledge(worker, id);
    }

    String processed() { return processed; }

    void plan(String revision, Collection<String> ids) {
        Plan plan = new Plan(revision, ids.size());
        int number = 0;
        for (String id : ids) {
            if (inherited.containsKey(id) || pending.putIfAbsent(id, new Split(plan, ++number)) != null) {
                throw new IllegalStateException("Overlapping split IDs");
            }
        }
        plans.add(plan);
        advance();
    }

    void assign(int worker, String id) {
        Split split = pending.get(id);
        if (split == null) {
            inherited.put(id, worker);
            return;
        }
        if (split.owner != null) split.owner.assigned.remove(split);
        split.owner = workers.computeIfAbsent(worker, Reader::new);
        split.owner.assigned.add(split);
        changed = true;
    }

    void acknowledge(int worker, String id) {
        var split = pending.get(id);
        if (split == null) {
            if (inherited.remove(id, worker)) {
                recovering.clear(worker);
                advance();
            }
            return;
        }
        if (split.owner == null || split.owner.subtask != worker) return;
        recovering.clear(worker);
        pending.remove(id);
        var reader = workers.computeIfAbsent(worker, Reader::new);
        reader.assigned.remove(split);
        reader.last = split.plan.revision;
        reader.lastSplit = split.number;
        reader.completed++;
        split.plan.finished++;
        advance();
    }

    void returned(int worker, String id) {
        Split split = pending.get(id);
        if (split == null) {
            inherited.put(id, -1);
            return;
        }
        if (split.owner != null && split.owner.subtask == worker) {
            split.owner.assigned.remove(split);
            split.owner = null;
            changed = true;
        }
    }

    private void advance() {
        if (!recovering.isEmpty() || !inherited.isEmpty()) return;
        changed = true;
        while (!plans.isEmpty() && plans.getFirst().finished == plans.getFirst().total) {
            var done = plans.removeFirst();
            processed = done.revision;
            completed.accept(summary(done));
        }
    }

    // Coalesce changes. An unchanged reader never emits a heartbeat.
    Progress takeProgress() {
        if (!changed || plans.isEmpty() || !recovering.isEmpty() || !inherited.isEmpty()) return null;
        changed = false;
        return summary(plans.getFirst());
    }

    private Progress summary(Plan plan) {
        return new Progress(plan.revision, plan.total, plan.finished, workers.size() > 1024
                ? List.of() : workers.values().stream().map(Reader::summary).toList());
    }
}
