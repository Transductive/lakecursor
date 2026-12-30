package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.source.HoodieSource;
import org.apache.hudi.source.enumerator.HoodieSplitEnumeratorState;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Objects;

/**
 * Reports acknowledged Hudi Source V2 batches from the Flink coordinator.
 * Hudi still owns the source readers, splits, checkpoint state and serializers.
 * Keep the original source UID when attaching or removing this wrapper.
 * <pre>{@code
 * var watched = LakecursorHudiFlink.wrap(hoodie, "lakecursor", "orders-rollup");
 * var orders = env.fromSource(watched, watermarks, "Orders", rowType).uid("orders-source");
 * }</pre>
 * <p>The short forms read Hudi 1.2.1's private metadata client field once.
 * Use the explicit metadata client overload to avoid that dependency.
 * @param <T> element type of the wrapped source
 * @serial exclude
 */
public final class LakecursorHudiFlink<T> implements Source<T, HoodieSourceSplit, HoodieSplitEnumeratorState> {
    private static final Logger LOG = LoggerFactory.getLogger(LakecursorHudiFlink.class);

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
     * @param endpoint Lakecursor server address
     * @param consumer stable reader name
     * @return the monitored source, or the original source if metadata is inaccessible
     */
    public static <T> Source<T, HoodieSourceSplit, HoodieSplitEnumeratorState> wrap(
            HoodieSource<T> source, String endpoint, String consumer) {
        var table = HudiFlinkAdapter.metadata(source);
        if (table == null) return source;
        String dataset;
        try {
            dataset = HudiTimeline.dataset(table);
        } catch (RuntimeException | LinkageError unavailable) {
            LOG.warn("Lakecursor could not identify the Hudi table. Supply a dataset alias to enable reporting.");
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
        var table = HudiFlinkAdapter.metadata(source);
        return table == null ? source : wrap(source, table, config);
    }

    private LakecursorHudiFlink(HoodieSource<T> source, HoodieTableMetaClient metaClient, Config config) {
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
    public static <T> LakecursorHudiFlink<T> wrap(HoodieSource<T> source,
                                                  HoodieTableMetaClient metaClient, Config config) {
        if (source.getBoundedness() != Boundedness.CONTINUOUS_UNBOUNDED) {
            throw new IllegalArgumentException("Expected a streaming Hudi Source V2");
        }
        return new LakecursorHudiFlink<>(source, metaClient, config);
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
        return observe(context, null);
    }

    @Override public SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<HoodieSourceSplit> context, HoodieSplitEnumeratorState state) throws Exception {
        return observe(context, state);
    }

    private SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> observe(
            SplitEnumeratorContext<HoodieSourceSplit> context, HoodieSplitEnumeratorState state) throws Exception {
        var observer = new FlinkObserver<HoodieSourceSplit, HoodieSplitEnumeratorState>(context);
        var delegate = state == null ? source.createEnumerator(observer) : source.restoreEnumerator(observer, state);
        return observer.attach(delegate, state, () -> new HudiFlinkAdapter(config, metaClient));
    }
}
