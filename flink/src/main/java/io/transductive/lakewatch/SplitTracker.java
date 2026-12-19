package io.transductive.lakewatch;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Consumer;

/** Coordinator thread only. File ranges identify work within a plan. Workers own it temporarily. */
final class SplitTracker {
    record Worker(int subtask, String current, int split, String last_finished, int last_split,
                  long completed) {}
    record Progress(String revision, int total, int finished, List<Worker> workers) {}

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
        boolean restored;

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

    // Persist unfinished work, never worker indices or attempt-local counts.
    record Open(String key, int number, boolean assigned) {}
    record SavedPlan(String revision, int total, List<Open> open) {}
    record State(String processed, List<SavedPlan> plans) {}

    private final ArrayDeque<Plan> plans = new ArrayDeque<>();
    private final Map<String, Split> pending = new HashMap<>();
    private final TreeMap<Integer, Reader> workers = new TreeMap<>();
    private final Consumer<Progress> completed;
    private String processed;
    private boolean changed;

    SplitTracker(Consumer<Progress> completed) {
        this.completed = completed;
    }

    private static String key(String id) {
        return UUID.nameUUIDFromBytes(id.getBytes(StandardCharsets.UTF_8)).toString();
    }

    State snapshot() {
        Map<Plan, List<Open>> remaining = new LinkedHashMap<>();
        for (var plan : plans) remaining.put(plan, new ArrayList<>());
        pending.forEach((key, split) -> remaining.get(split.plan)
                .add(new Open(key, split.number, split.owner != null || split.restored)));
        return new State(processed, plans.stream()
                .map(p -> new SavedPlan(p.revision, p.total, remaining.get(p))).toList());
    }

    void restore(State state) {
        processed = state.processed;
        for (var saved : state.plans) {
            var plan = new Plan(saved.revision, saved.total);
            plan.finished = saved.total - saved.open.size();
            plans.add(plan);
            for (var open : saved.open) {
                var split = new Split(plan, open.number);
                split.restored = open.assigned;
                pending.put(open.key, split);
            }
        }
        changed = true;
    }

    String processed() { return processed; }

    void plan(String revision, Collection<String> ids) {
        Plan plan = new Plan(revision, ids.size());
        int number = 0;
        for (String id : ids) {
            if (pending.putIfAbsent(key(id), new Split(plan, ++number)) != null) {
                throw new IllegalStateException("Overlapping split IDs");
            }
        }
        plans.add(plan);
        advance();
    }

    void assign(int worker, String id) {
        Split split = pending.get(key(id));
        if (split == null) throw new IllegalStateException("Assignment outside observed plans");
        if (split.owner != null) split.owner.assigned.remove(split);
        split.owner = workers.computeIfAbsent(worker, Reader::new);
        split.owner.assigned.add(split);
        split.restored = false;
        changed = true;
    }

    void acknowledge(int worker, String id) {
        String key = key(id);
        var split = pending.get(key);
        if (split == null) return;
        // Flink can restore multiple open splits directly on a different reader. A late
        // acknowledgement for one must never erase another assignment to that worker.
        if (!split.restored && (split.owner == null || split.owner.subtask != worker)) return;
        pending.remove(key);
        var reader = workers.computeIfAbsent(worker, Reader::new);
        reader.assigned.remove(split);
        reader.last = split.plan.revision;
        reader.lastSplit = split.number;
        reader.completed++;
        split.plan.finished++;
        advance();
    }

    void returned(int worker, String id) {
        Split split = pending.get(key(id));
        if (split == null) return;
        if (split.owner != null && split.owner.subtask == worker) {
            split.owner.assigned.remove(split);
            split.owner = null;
            changed = true;
        }
        split.restored = false;
    }

    private void advance() {
        changed = true;
        while (!plans.isEmpty() && plans.getFirst().finished == plans.getFirst().total) {
            var done = plans.removeFirst();
            processed = done.revision;
            completed.accept(summary(done));
        }
    }

    // Coalesce changes. An unchanged reader never emits a heartbeat.
    Progress takeProgress() {
        if (!changed || plans.isEmpty()) return null;
        changed = false;
        return summary(plans.getFirst());
    }

    private Progress summary(Plan plan) {
        return new Progress(plan.revision, plan.total, plan.finished, workers.size() > 1024
                ? List.of() : workers.values().stream().map(Reader::summary).toList());
    }
}
