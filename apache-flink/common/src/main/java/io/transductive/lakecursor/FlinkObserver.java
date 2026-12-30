package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;

/** Coordinator-thread observer. Native calls always execute outside the observation guard. */
final class FlinkObserver<S extends SourceSplit, C> implements SplitEnumerator<S, C>,
        SplitEnumeratorContext<S>, SupportsHandleExecutionAttemptSourceEvent {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkObserver.class);
    private final SplitEnumeratorContext<S> context;
    private final CheckpointBarriers barriers = new CheckpointBarriers();
    private SplitEnumerator<S, C> delegate;
    private SourceAdapter<S, C> adapter;
    private final SplitTracker tracker = new SplitTracker(p -> adapter.processed(p));
    private boolean enabled;
    private boolean progressEnabled = true;
    private boolean checkpointEnabled = true;

    FlinkObserver(SplitEnumeratorContext<S> context) {
        this.context = context;
    }

    // The connector needs this context to construct its enumerator. Only then can
    // we inspect the native planner. On setup failure return the original enumerator.
    SplitEnumerator<S, C> attach(SplitEnumerator<S, C> delegate, C restored,
                                  Callable<SourceAdapter<S, C>> factory) {
        this.delegate = delegate;
        enabled = true;
        observe(() -> {
            adapter = factory.call();
            if (restored != null) tracker.beginRestore(context.currentParallelism(), adapter.pending(restored));
        });
        return enabled ? this : delegate;
    }

    @FunctionalInterface
    private interface Observation { void run() throws Exception; }

    // An incomplete plan could falsely advance a position. Stop this execution's
    // observer if the plan or assignment stream is no longer trustworthy.
    private void observe(Observation action) {
        if (!enabled) return;
        try {
            action.run();
        } catch (Exception | LinkageError failure) {
            LOG.warn("Lakecursor reporting suspended ({})", failure.getClass().getSimpleName());
            detach();
        }
    }

    private void detach() {
        enabled = false;
        if (adapter == null) return;
        try {
            adapter.close();
        } catch (RuntimeException | LinkageError failure) {
            LOG.warn("Lakecursor cleanup failed ({})", failure.getClass().getSimpleName());
        } finally {
            adapter = null;
        }
    }

    @Override public void start() {
        delegate.start();
        if (!enabled) return;
        try {
            context.callAsync(() -> true, (ignored, error) -> flushProgress(), 0L, 250L);
        } catch (RuntimeException | LinkageError failure) {
            progressEnabled = false;
            LOG.warn("Lakecursor worker progress scheduling unavailable ({})", failure.getClass().getSimpleName());
        }
    }

    private void flushProgress() {
        if (!enabled || !progressEnabled) return;
        try {
            var progress = tracker.takeProgress();
            if (progress != null) adapter.progress(progress);
        } catch (RuntimeException | LinkageError failure) {
            progressEnabled = false;
            LOG.warn("Lakecursor worker progress unavailable ({})", failure.getClass().getSimpleName());
        }
    }

    @Override public <R> void callAsync(Callable<R> task, BiConsumer<R, Throwable> handler,
                                        long delay, long period) {
        context.callAsync(task, (result, error) -> {
            if (result != null && error == null) observe(() -> adapter.discovered(result, tracker));
            handler.accept(result, error);
        }, delay, period);
    }

    @Override public void assignSplits(SplitsAssignment<S> assignment) {
        context.assignSplits(assignment);
        observe(() -> assignment.assignment().forEach((worker, splits) ->
                splits.forEach(split -> tracker.assign(worker, adapter.workerId(split)))));
    }

    @Override public void addSplitsBack(List<S> splits, int worker) {
        observe(() -> splits.forEach(split -> tracker.returned(worker, adapter.workerId(split))));
        delegate.addSplitsBack(splits, worker);
    }

    @Override public void handleSourceEvent(int worker, SourceEvent event) {
        observe(() -> adapter.acknowledge(event, worker, tracker));
        delegate.handleSourceEvent(worker, event);
    }

    @Override public void handleSourceEvent(int worker, int attempt, SourceEvent event) {
        observe(() -> adapter.acknowledge(event, worker, tracker));
        if (delegate instanceof SupportsHandleExecutionAttemptSourceEvent attempts) {
            attempts.handleSourceEvent(worker, attempt, event);
        } else {
            delegate.handleSourceEvent(worker, event);
        }
    }

    @Override public C snapshotState(long id) throws Exception {
        C state = delegate.snapshotState(id);
        if (enabled && checkpointEnabled && tracker.processed() != null) barriers.capture(id, tracker.processed());
        return state;
    }

    @Override public void notifyCheckpointComplete(long id) throws Exception {
        delegate.notifyCheckpointComplete(id);
        if (!enabled || !checkpointEnabled) return;
        String revision = barriers.complete(id);
        if (revision == null) return;
        try {
            adapter.checkpoint(revision);
        } catch (RuntimeException | LinkageError failure) {
            checkpointEnabled = false;
            LOG.warn("Lakecursor checkpoint reporting unavailable ({})", failure.getClass().getSimpleName());
        }
    }

    @Override public void notifyCheckpointAborted(long id) throws Exception {
        delegate.notifyCheckpointAborted(id);
        barriers.abort(id);
    }

    @Override public void close() throws IOException {
        enabled = false;
        try { delegate.close(); } finally { detach(); }
    }

    @Override public void addReader(int id) { delegate.addReader(id); }
    @Override public void handleSplitRequest(int id, String host) { delegate.handleSplitRequest(id, host); }
    @Override public SplitEnumeratorMetricGroup metricGroup() { return context.metricGroup(); }
    @Override public int currentParallelism() { return context.currentParallelism(); }
    @Override public Map<Integer, ReaderInfo> registeredReaders() { return context.registeredReaders(); }
    @Override public Map<Integer, Map<Integer, ReaderInfo>> registeredReadersOfAttempts() {
        return context.registeredReadersOfAttempts();
    }
    @Override public void signalNoMoreSplits(int worker) { context.signalNoMoreSplits(worker); }
    @Override public void sendEventToSourceReader(int worker, SourceEvent event) {
        context.sendEventToSourceReader(worker, event);
    }
    @Override public void sendEventToSourceReader(int worker, int attempt, SourceEvent event) {
        context.sendEventToSourceReader(worker, attempt, event);
    }
    @Override public void setIsProcessingBacklog(boolean backlog) { context.setIsProcessingBacklog(backlog); }
    @Override public void runInCoordinatorThread(Runnable action) { context.runInCoordinatorThread(action); }
    @Override public <R> void callAsync(Callable<R> task, BiConsumer<R, Throwable> handler) {
        context.callAsync(task, handler);
    }
}
