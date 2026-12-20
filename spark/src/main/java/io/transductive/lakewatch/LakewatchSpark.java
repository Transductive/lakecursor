package io.transductive.lakewatch;

import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQueryListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Observes one named Structured Streaming query with a single incremental Iceberg
 * source on the main branch. The driver refreshes table metadata in the background
 * when a micro-batch advances. An exclusive file offset can indicate partial work
 * while processing lag remains anchored to the last completed snapshot.
 *
 * <p>Register before starting the query. The listener never changes the query plan,
 * checkpoint files or executor code. Reporting is best effort and uses a bounded queue.
 * <pre>{@code
 * String table = "prod.sales.orders";
 * var orders = spark.readStream().format("iceberg").load(table);
 * try (var listener = LakewatchSpark.watch(spark, endpoint, "rollup", table)) {
 *     var query = orders.writeStream().queryName("rollup")
 *             .format("parquet").option("path", outputPath)
 *             .option("checkpointLocation", checkpointPath).start();
 *     query.awaitTermination();
 * }
 * }</pre>
 * @serial exclude
 */
public final class LakewatchSpark extends StreamingQueryListener implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(LakewatchSpark.class);

    /**
     * Driver-side query selection and reporting settings.
     * Configure authentication and an optional forward proxy in the driver environment.
     * @param endpoint gRPC host (default port 50051), grpcs:// for TLS, or an explicit HTTP(S) JSON URL
     * @param queryName unique name passed to the streaming writer
     * @param table catalog identifier resolved by the same Spark session as the query
     * @param dataset stable Lakewatch label, shared with other readers of this table
     * @param reportCheckpoints true only when the application uses durable checkpoint storage
     */
    public record Config(String endpoint, String queryName, String table, String dataset,
                         boolean reportCheckpoints) {
        /**
         * Creates a validated configuration.
         * @param endpoint gRPC host (default port 50051), grpcs:// for TLS, or an explicit HTTP(S) JSON URL
         * @param queryName streaming writer name
         * @param table catalog table identifier
         * @param dataset shared table label
         * @param reportCheckpoints whether durable commits are reported
         * @throws IllegalArgumentException for invalid endpoints or blank identifiers
         */
        public Config {
            ReportTransport.endpoint(endpoint);
            if (queryName.isBlank() || table.isBlank() || dataset.isBlank()) {
                throw new IllegalArgumentException("Expected an endpoint, query name, table and dataset");
            }
        }
    }

    /**
     * Registers a processing-only listener using the table identifier as the dataset.
     * @param spark session that will run the query
     * @param endpoint gRPC host (default port 50051), grpcs:// for TLS, or an explicit HTTP(S) JSON URL
     * @param queryName stable name of the query to observe
     * @param table catalog identifier of the Iceberg source
     * @return registration to close after the query finishes
     */
    public static LakewatchSpark watch(SparkSession spark, String endpoint, String queryName, String table) {
        return watch(spark, new Config(endpoint, queryName, table, table, false));
    }

    /**
     * Registers the listener with an explicit dataset alias and checkpoint policy.
     * A new execution of the named query starts a fresh reporting run.
     * @param spark session that owns the query
     * @param config selection and reporting policy
     * @return registration that can be closed while the query continues
     */
    public static LakewatchSpark watch(SparkSession spark, Config config) {
        var listener = new LakewatchSpark(spark, config);
        spark.streams().addListener(listener);
        return listener;
    }

    private final SparkSession spark;
    private final Config config;
    private final ReportTransport transport;
    private final ThreadPoolExecutor worker = new ThreadPoolExecutor(
            1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(128), task -> {
                var t = new Thread(task, "lakewatch-spark");
                t.setDaemon(true);
                return t;
            });
    private volatile Run run;

    private LakewatchSpark(SparkSession spark, Config config) {
        this.spark = spark;
        this.config = config;
        this.transport = new ReportTransport(config.endpoint(), SparkReports.JSON::writeValueAsBytes);
    }

    @Override public synchronized void onQueryStarted(QueryStartedEvent event) {
        if (!config.queryName().equals(event.name())) return;
        try {
            run = new Run(event.runId(), Instant.parse(event.timestamp()).toEpochMilli());
        } catch (RuntimeException error) {
            LOG.warn("Lakewatch could not identify the Spark run", error);
        }
    }

    @Override public void onQueryProgress(QueryProgressEvent event) {
        var current = run;
        var progress = event.progress();
        if (current == null || !current.id.equals(progress.runId())) return;
        var sources = progress.sources();
        if (sources.length != 1) return;
        var source = sources[0];
        if (source.description() == null ||
                !source.description().startsWith("org.apache.iceberg.spark.source.SparkMicroBatchStream@")) return;
        String start = source.startOffset(), end = source.endOffset();
        if (end == null || end.equals(start)) return;
        long batch = progress.batchId();
        long time = System.currentTimeMillis();
        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("batch_id", batch);
        if (source.numInputRows() >= 0) metrics.put("input_rows", source.numInputRows());
        if (progress.batchDuration() >= 0) metrics.put("duration_ms", progress.batchDuration());
        addRate(metrics, "input_rows_per_second", source.inputRowsPerSecond());
        addRate(metrics, "processed_rows_per_second", source.processedRowsPerSecond());
        try {
            worker.execute(() -> current.report(batch, start, end, time, metrics));
        } catch (RejectedExecutionException dropped) {
            if (!worker.isShutdown()) LOG.warn("Lakewatch queue full, skipped Spark batch {}", batch);
        }
    }

    private static void addRate(Map<String, Object> fields, String key, double n) {
        if (Double.isFinite(n) && n >= 0) fields.put(key, n);
    }

    @Override public synchronized void onQueryTerminated(QueryTerminatedEvent event) {
        if (run != null && run.id.equals(event.runId())) run = null;
    }

    // This state belongs to a single execution and is only used by the reporting thread.
    private final class Run {
        final UUID id;
        final SparkReports reports;
        IcebergProgress tracker;
        long lastBatch = -1;

        Run(UUID id, long started) {
            this.id = id;
            reports = new SparkReports(config, started, transport);
        }

        void report(long batch, String start, String end, long time, Map<String, Object> metrics) {
            if (batch <= lastBatch) return;
            try {
                var offset = IcebergProgress.Offset.parse(end);
                if (offset == null) return;
                if (tracker == null) {
                    tracker = new IcebergProgress(Spark3Util.loadIcebergTable(spark, config.table()),
                            reports, config.reportCheckpoints());
                }
                tracker.advance(IcebergProgress.Offset.parse(start), offset, time, metrics);
                lastBatch = batch;
            } catch (Exception | LinkageError failure) {
                // Do not leak catalog paths, offset JSON or credentials into logs.
                LOG.warn("Lakewatch skipped Spark batch {} ({})", batch, failure.getClass().getSimpleName());
            }
        }
    }

    /** Detaches the listener and allows pending reports up to three seconds to drain. */
    @Override public void close() {
        spark.streams().removeListener(this);
        run = null;
        worker.shutdown();
        try {
            if (!worker.awaitTermination(3, TimeUnit.SECONDS)) worker.shutdownNow();
        } catch (InterruptedException interrupted) {
            worker.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            transport.close();
        }
    }
}
