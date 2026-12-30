package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.enumerator.IcebergEnumeratorState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;

/**
 * Observes a streaming Iceberg source from its Flink coordinator.
 * The original assigner, worker readers, split serializer and enumerator state remain in use.
 * Keep the source UID stable when adding or removing this wrapper around a savepoint.
 * <pre>{@code
 * var watched = LakecursorIceberg.wrap(iceberg, "lakecursor", "orders-rollup");
 * var orders = env.fromSource(watched, watermarks, "Orders", rowType).uid("orders-source");
 * }</pre>
 * <p>The short form discovers the dataset and branch on the coordinator. Use
 * {@link #wrap(IcebergSource, LakecursorClient.Config)} to share an alias across catalogs.
 *
 * <p>Processing advances through consecutive completed plans. Metadata discovery can
 * reveal a newer head while workers still have open splits. Only an acknowledged
 * checkpoint can advance the recovery pointer. On restore a fresh execution reports
 * what the coordinator can establish from new plans.
 *
 * @param <T> element type produced by the wrapped source
 * @serial exclude
 */
public final class LakecursorIceberg<T> implements Source<T, IcebergSourceSplit, IcebergEnumeratorState> {
    private final IcebergSource<T> source;
    private final String endpoint;
    private final String consumer;
    private final LakecursorClient.Config config;

    /**
     * Uses the planner's table name and branch without another catalog request.
     * Path-based tables use an Iceberg UUID label. Use the configuration overload
     * to supply a shared alias for readers with different catalog names.
     * @param <T> element type
     * @param source existing streaming source
     * @param endpoint Lakecursor server address
     * @param consumer stable name of this logical reader
     * @return a wrapper preserving the Iceberg source state format
     */
    public static <T> LakecursorIceberg<T> wrap(IcebergSource<T> source, String endpoint, String consumer) {
        ReportTransport.endpoint(endpoint);
        if (consumer.isBlank()) throw new IllegalArgumentException("Expected a reader name");
        return new LakecursorIceberg<>(source, endpoint, consumer, null);
    }

    /**
     * Wraps a source built with {@code streaming(true)} for use with {@code env.fromSource}.
     * The reference label must agree with the branch configured on the source.
     * <pre>{@code
     * var reader = new LakecursorClient.Config(
     *     "https://metrics.example.org/lakecursor/", "prod.sales.orders", "orders", "main");
     * var watched = LakecursorIceberg.wrap(iceberg, reader);
     * }</pre>
     * @param <T> element type
     * @param source existing Iceberg source
     * @param config stable reader identity and reporting endpoint
     * @return a source with the original state format
     */
    public static <T> LakecursorIceberg<T> wrap(IcebergSource<T> source, LakecursorClient.Config config) {
        return new LakecursorIceberg<>(source, config.endpoint(), config.consumer(), config);
    }

    private LakecursorIceberg(IcebergSource<T> source, String endpoint, String consumer, LakecursorClient.Config config) {
        this.endpoint = endpoint;
        this.consumer = consumer;
        this.source = source;
        this.config = config;
    }

    @Override public Boundedness getBoundedness() { return source.getBoundedness(); }
    @Override public SourceReader<T, IcebergSourceSplit> createReader(SourceReaderContext context) {
        return source.createReader(context);
    }
    @Override public SimpleVersionedSerializer<IcebergSourceSplit> getSplitSerializer() {
        return source.getSplitSerializer();
    }

    // Both serializers and the state itself belong solely to Iceberg.
    @Override public SimpleVersionedSerializer<IcebergEnumeratorState> getEnumeratorCheckpointSerializer() {
        return source.getEnumeratorCheckpointSerializer();
    }

    @Override public SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState> createEnumerator(
            SplitEnumeratorContext<IcebergSourceSplit> context) {
        return observe(context, null);
    }

    @Override public SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<IcebergSourceSplit> context, IcebergEnumeratorState state) {
        return observe(context, state);
    }

    private SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState> observe(
            SplitEnumeratorContext<IcebergSourceSplit> context, IcebergEnumeratorState state) {
        if (getBoundedness() != Boundedness.CONTINUOUS_UNBOUNDED) {
            return state == null ? source.createEnumerator(context) : source.restoreEnumerator(context, state);
        }
        var observer = new FlinkObserver<IcebergSourceSplit, IcebergEnumeratorState>(context);
        var delegate = state == null ? source.createEnumerator(observer) : source.restoreEnumerator(observer, state);
        return observer.attach(delegate, state, () -> new IcebergFlinkAdapter(delegate, endpoint, consumer, config));
    }
}
