package io.transductive.lakewatch;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.source.HoodieSource;
import org.apache.hudi.source.enumerator.HoodieSplitEnumeratorState;
import org.apache.hudi.source.split.HoodieContinuousSplitBatch;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.SplitRequestEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;

/**
 * Reports acknowledged Hudi Source V2 batches from the Flink coordinator.
 * Hudi still owns the source readers, splits, checkpoint state and serializers.
 * Keep the original source UID when attaching or removing this wrapper.
 * <pre>{@code
 * var watched = LakewatchHudiFlink.wrap(hoodie, "lakewatch", "orders-rollup");
 * var orders = env.fromSource(watched, watermarks, "Orders", rowType).uid("orders-source");
 * }</pre>
 * <p>The short forms read Hudi 1.2.1's private metadata client field once.
 * Use the explicit metadata client overload to avoid that dependency.
 * @param <T> element type of the wrapped source
 * @serial exclude
 */
public final class LakewatchHudiFlink<T> implements Source<T, HoodieSourceSplit, HoodieSplitEnumeratorState> {
    private static final Logger LOG = LoggerFactory.getLogger(LakewatchHudiFlink.class);

    /**
     * Stable reporter identity. Basic credentials and forward proxy settings come from the JobManager.
     * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
     * @param dataset catalog-qualified alias shared across readers
     * @param consumer distinct logical source name
     * @serial exclude
     */
    public record Config(String endpoint, String dataset, String consumer) implements Serializable {
        /**
         * Validates the endpoint and identity.
         * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
         * @param dataset table label
         * @param consumer logical reader name
         * @throws IllegalArgumentException if the URL or labels are invalid
         */
        public Config {
            ReportTransport.endpoint(endpoint);
            if (dataset.isBlank() || consumer.isBlank()) throw new IllegalArgumentException("Blank reader identity");
        }
    }

    private final HoodieSource<T> source;
    private final HoodieTableMetaClient metaClient;
    private final Config config;

    /**
     * Wraps the native streaming source and uses its configured database and table name.
     * If Hudi exposes only a table name, use the configuration overload to disambiguate catalogs.
     * @param <T> element type
     * @param source existing Hudi Source V2
     * @param endpoint Lakewatch server address
     * @param consumer stable reader name
     * @return the monitored source, or the original source if metadata is inaccessible
     */
    public static <T> Source<T, HoodieSourceSplit, HoodieSplitEnumeratorState> wrap(
            HoodieSource<T> source, String endpoint, String consumer) {
        var table = metadata(source);
        if (table == null) return source;
        String dataset;
        try {
            dataset = HudiTimeline.dataset(table);
        } catch (RuntimeException | LinkageError unavailable) {
            LOG.warn("Lakewatch could not identify the Hudi table. Supply a dataset alias to enable reporting.");
            return source;
        }
        return wrap(source, table, new Config(endpoint, dataset, consumer));
    }

    /**
     * Uses an explicit dataset alias with the source's existing metadata client.
     * @param <T> element type
     * @param source existing Hudi Source V2
     * @param config reporting settings
     * @return the monitored source, or the original source if metadata is inaccessible
     */
    public static <T> Source<T, HoodieSourceSplit, HoodieSplitEnumeratorState> wrap(
            HoodieSource<T> source, Config config) {
        var table = metadata(source);
        return table == null ? source : wrap(source, table, config);
    }

    // Hudi 1.2.1 has no public accessor. Never open a second catalog client here.
    private static HoodieTableMetaClient metadata(HoodieSource<?> source) {
        try {
            var field = HoodieSource.class.getDeclaredField("metaClient");
            field.setAccessible(true);
            var table = (HoodieTableMetaClient) field.get(source);
            if (table != null) return table;
        } catch (ReflectiveOperationException | RuntimeException | LinkageError unavailable) {
            // Keep Hudi usable across connector changes.
        }
        LOG.warn("Lakewatch could not read Hudi metadata. Pass the metadata client explicitly to enable reporting.");
        return null;
    }

    private LakewatchHudiFlink(HoodieSource<T> source, HoodieTableMetaClient metaClient, Config config) {
        this.source = source;
        this.metaClient = Objects.requireNonNull(metaClient);
        this.config = Objects.requireNonNull(config);
    }

    /**
     * Wraps an existing unbounded Hudi 1.2.1 DataStream source before {@code env.fromSource}.
     * Tracking uses the completion time of the latest fully acknowledged batch.
     * The metadata client must refer to the same table as the source.
     * @param <T> source element type
     * @param source existing Hudi Source V2
     * @param metaClient table metadata used to observe the active timeline
     * @param config endpoint and logical reader identity
     * @return a source with the original reader and checkpoint format
     * @throws IllegalArgumentException if the source is bounded
     */
    public static <T> LakewatchHudiFlink<T> wrap(HoodieSource<T> source,
                                                  HoodieTableMetaClient metaClient, Config config) {
        if (source.getBoundedness() != Boundedness.CONTINUOUS_UNBOUNDED) {
            throw new IllegalArgumentException("Expected a streaming Hudi Source V2");
        }
        return new LakewatchHudiFlink<>(source, metaClient, config);
    }

    @Override public Boundedness getBoundedness() { return source.getBoundedness(); }
    @Override public SourceReader<T, HoodieSourceSplit> createReader(SourceReaderContext context) throws Exception {
        return source.createReader(context);
    }
    @Override public SimpleVersionedSerializer<HoodieSourceSplit> getSplitSerializer() {
        return source.getSplitSerializer();
    }

    // Both serializers and the state itself belong solely to Hudi.
    @Override public SimpleVersionedSerializer<HoodieSplitEnumeratorState> getEnumeratorCheckpointSerializer() {
        return source.getEnumeratorCheckpointSerializer();
    }

    @Override public SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> createEnumerator(
            SplitEnumeratorContext<HoodieSourceSplit> context) throws Exception {
        return new Coordinator(context, null);
    }

    @Override public SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<HoodieSourceSplit> context, HoodieSplitEnumeratorState state) throws Exception {
        return new Coordinator(context, state);
    }

    private final class Coordinator implements SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState>,
            SplitEnumeratorContext<HoodieSourceSplit>, SupportsHandleExecutionAttemptSourceEvent {
        private final SplitEnumeratorContext<HoodieSourceSplit> context;
        private final SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> delegate;
        private final HudiFlinkReporter client = new HudiFlinkReporter(config, metaClient);
        private final SplitTracker tracker = new SplitTracker(client::processed);
        private final TreeMap<Long, String> barriers = new TreeMap<>();
        private String checkpointed;
        private boolean enabled = true;

        Coordinator(SplitEnumeratorContext<HoodieSourceSplit> context, HoodieSplitEnumeratorState state) throws Exception {
            this.context = context;
            delegate = state == null ? source.createEnumerator(this)
                    : source.restoreEnumerator(this, state);
            if (state != null) observe(() -> tracker.beginRestore(context.currentParallelism(),
                    state.getPendingSplitStates().stream().map(s -> s.getSplit().splitId()).toList()));
        }

        // Never swallow a Flink or Hudi exception. Only disable the observer on instrumentation failure.
        private void observe(Observation action) {
            if (!enabled) return;
            try {
                action.run();
            } catch (Exception | LinkageError error) {
                enabled = false;
                LOG.warn("Lakewatch reporting suspended. Hudi continues reading.", error);
            }
        }

        @Override public void start() {
            delegate.start();
            if (enabled) {
                context.callAsync(() -> true, (ignored, error) -> observe(() -> {
                    var progress = tracker.takeProgress();
                    if (progress != null) client.progress(progress);
                }), 0L, 250L);
            }
        }

        @Override public <R> void callAsync(Callable<R> task, BiConsumer<R, Throwable> handler,
                                            long delay, long period) {
            context.callAsync(task, (result, error) -> {
                if (result instanceof HoodieContinuousSplitBatch batch && error == null) {
                    observe(() -> discovered(batch));
                }
                handler.accept(result, error);
            }, delay, period);
        }

        private void discovered(HoodieContinuousSplitBatch batch) {
            if (batch.getSplits().isEmpty()) return;
            // Hudi uses requested time for getEndInstant(). Only getOffset() is a completion time.
            String offset = batch.getOffset();
            if (offset == null || !offset.matches("[0-9]{17}")) {
                throw new IllegalArgumentException("Missing Hudi completion time");
            }
            client.discovered(batch.getEndInstant(), offset);
            tracker.plan(offset, batch.getSplits().stream().map(HoodieSourceSplit::splitId).toList());
        }

        @Override public void assignSplits(SplitsAssignment<HoodieSourceSplit> assignment) {
            context.assignSplits(assignment);
            observe(() -> assignment.assignment().forEach((worker, splits) ->
                    splits.forEach(split -> tracker.assign(worker, split.splitId()))));
        }

        @Override public void addSplitsBack(List<HoodieSourceSplit> splits, int worker) {
            observe(() -> splits.forEach(split -> tracker.returned(worker, split.splitId())));
            delegate.addSplitsBack(splits, worker);
        }

        private void acknowledge(int worker, SourceEvent event) {
            if (event instanceof SplitRequestEvent request) {
                observe(() -> tracker.request(worker, request.finishedSplitIds()));
            }
        }
        @Override public void handleSourceEvent(int worker, SourceEvent event) {
            acknowledge(worker, event);
            delegate.handleSourceEvent(worker, event);
        }
        @Override public void handleSourceEvent(int worker, int attempt, SourceEvent event) {
            acknowledge(worker, event);
            ((SupportsHandleExecutionAttemptSourceEvent) delegate).handleSourceEvent(worker, attempt, event);
        }

        @Override public HoodieSplitEnumeratorState snapshotState(long id) throws Exception {
            HoodieSplitEnumeratorState state = delegate.snapshotState(id);
            observe(() -> {
                if (tracker.processed() != null) barriers.put(id, tracker.processed());
            });
            return state;
        }
        @Override public void notifyCheckpointComplete(long id) throws Exception {
            delegate.notifyCheckpointComplete(id);
            observe(() -> {
                String revision = barriers.get(id);
                barriers.headMap(id, true).clear();
                if (revision != null && !revision.equals(checkpointed)) {
                    client.checkpoint(revision);
                    checkpointed = revision;
                }
            });
        }
        @Override public void notifyCheckpointAborted(long id) throws Exception {
            delegate.notifyCheckpointAborted(id);
            barriers.remove(id);
        }
        @Override public void close() throws IOException {
            enabled = false;
            try { delegate.close(); } finally { client.close(); }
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

    @FunctionalInterface
    private interface Observation { void run() throws Exception; }
}
