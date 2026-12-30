package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.*;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.*;

/** Exercise the same coordinator contract in both connector classpaths. */
class FlinkObserverTest {
    record Split(String splitId) implements SourceSplit {}
    record Finished(String id) implements SourceEvent {}

    private static final class Native implements SplitEnumerator<Split, Object> {
        final Object state = new Object();
        int events;
        boolean closed;
        RuntimeException failure;

        @Override public void start() {}
        @Override public void addReader(int worker) {}
        @Override public void addSplitsBack(List<Split> splits, int worker) {}
        @Override public void handleSplitRequest(int worker, String host) {}
        @Override public void handleSourceEvent(int worker, SourceEvent event) { events++; }
        @Override public Object snapshotState(long id) {
            if (failure != null) throw failure;
            return state;
        }
        @Override public void close() { closed = true; }
    }

    private static final class Adapter implements SourceAdapter<Split, Object> {
        final List<String> processed = new ArrayList<>();
        final List<String> checkpoints = new ArrayList<>();
        int progress;
        boolean closed;

        @Override public Collection<String> pending(Object state) { return List.of(); }
        @Override public void discovered(Object result, SplitTracker tracker) {
            if ("unsupported".equals(result)) throw new NoSuchFieldError();
            tracker.plan(result.toString(), List.of(result.toString()));
        }
        @Override public void acknowledge(SourceEvent event, int worker, SplitTracker tracker) {
            tracker.request(worker, List.of(((Finished) event).id()));
        }
        @Override public void processed(SplitTracker.Progress p) { processed.add(p.revision()); }
        @Override public void progress(SplitTracker.Progress p) {
            progress++;
            throw new NoSuchMethodError();
        }
        @Override public void checkpoint(String revision) {
            checkpoints.add(revision);
            throw new IllegalStateException();
        }
        @Override public void close() { closed = true; }
    }

    private final Native delegate = new Native();
    private final Adapter adapter = new Adapter();
    private final List<BiConsumer<Object, Throwable>> callbacks = new ArrayList<>();
    private int handled;

    @SuppressWarnings("unchecked")
    private SplitEnumeratorContext<Split> context() {
        return (SplitEnumeratorContext<Split>) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SplitEnumeratorContext.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "callAsync" -> callbacks.add((BiConsumer<Object, Throwable>) args[1]);
                        case "assignSplits" -> { }
                        default -> throw new AssertionError(method.getName());
                    }
                    return null;
                });
    }

    private FlinkObserver<Split, Object> start() {
        var observer = new FlinkObserver<Split, Object>(context());
        assertSame(observer, observer.attach(delegate, null, () -> adapter));
        observer.start();
        observer.callAsync(() -> "poll", (result, error) -> handled++, 0L, 1000L);
        return observer;
    }

    private void finish(FlinkObserver<Split, Object> observer, String id) {
        callbacks.get(1).accept(id, null);
        observer.assignSplits(new SplitsAssignment<>(new Split(id), 0));
        callbacks.get(0).accept(true, null);
        observer.handleSourceEvent(0, new Finished(id));
    }

    @Test void optionalFailuresPreserveProcessingAndNativeState() throws Exception {
        try (var observer = start()) {
            finish(observer, "a");
            assertSame(delegate.state, observer.snapshotState(1));
            finish(observer, "b");
            observer.notifyCheckpointComplete(1);
            observer.snapshotState(2);
            observer.notifyCheckpointAborted(2);
            finish(observer, "c");
            assertEquals(List.of("a"), adapter.checkpoints);
            assertEquals(1, adapter.progress);
            assertEquals(List.of("a", "b", "c"), adapter.processed);
            assertEquals(3, delegate.events);
            delegate.failure = new IllegalArgumentException("native");
            assertSame(delegate.failure, assertThrows(IllegalArgumentException.class,
                    () -> observer.snapshotState(3)));
        }
        assertTrue(adapter.closed && delegate.closed);
    }

    @Test void unknownPlanSuspendsReportingButStillForwardsPollsAndEvents() throws Exception {
        try (var observer = start()) {
            finish(observer, "unsupported");
            finish(observer, "next");
            assertTrue(adapter.closed);
            assertTrue(adapter.processed.isEmpty());
            assertEquals(2, handled);
            assertEquals(2, delegate.events);
            assertSame(delegate.state, observer.snapshotState(2));
        }
    }

    @Test void unavailableAdapterFallsBackToNativeEnumerator() {
        var observer = new FlinkObserver<Split, Object>(context());
        assertSame(delegate, observer.attach(delegate, null, () -> { throw new NoSuchFieldException(); }));
    }
}
