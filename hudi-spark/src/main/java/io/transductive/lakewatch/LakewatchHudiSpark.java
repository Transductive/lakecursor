package io.transductive.lakewatch;

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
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
 * Watches a single Hudi V2 Structured Streaming source on the Spark driver.
 * Register before starting the named query. On each advancing batch, a bounded
 * background worker reads the active table timeline and reports the latest
 * completed write through the source offset. Reporting is best effort and does
 * not modify the query, checkpoint or executors.
 * <pre>{@code
 * try (var observer = LakewatchHudiSpark.watch(spark, endpoint, "rollup", path, "sales.orders")) {
 *     var query = spark.readStream().format("hudi").load(path)
 *             .writeStream().queryName("rollup")
 *             .format("parquet").option("path", outputPath)
 *             .option("checkpointLocation", checkpointPath).start();
 *     query.awaitTermination();
 * }
 * }</pre>
 * @serial exclude
 */
public final class LakewatchHudiSpark extends StreamingQueryListener implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(LakewatchHudiSpark.class);

    /**
     * Driver-side query selection and reporting settings.
     * Configure authentication and an optional forward proxy in the driver environment.
     * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
     * @param queryName unique name passed to the streaming writer
     * @param basePath Hudi table root passed to the streaming reader, never sent to Lakewatch
     * @param dataset stable Lakewatch label, shared with other readers of this table
     * @param reportCheckpoints true only when the application uses durable checkpoint storage
     */
    public record Config(String endpoint, String queryName, String basePath, String dataset,
                         boolean reportCheckpoints) {
        /**
         * Creates a validated configuration.
         * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
         * @param queryName streaming writer name
         * @param basePath Hudi table root
         * @param dataset shared table label
         * @param reportCheckpoints whether durable commits are reported
         * @throws IllegalArgumentException for invalid endpoints or blank identifiers
         */
        public Config {
            ReportTransport.endpoint(endpoint);
            if (queryName.isBlank() || basePath.isBlank() || dataset.isBlank()) {
                throw new IllegalArgumentException("Expected an endpoint, query name, base path and dataset");
            }
        }
    }

    /**
     * Registers a processing-only listener for a Hudi table version 8 or later.
     * @param spark session that owns the query
     * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
     * @param queryName stable name of the streaming query
     * @param basePath same table root used by the Hudi source
     * @param dataset stable public label shared with other readers
     * @return registration to close after the query finishes
     */
    public static LakewatchHudiSpark watch(SparkSession spark, String endpoint, String queryName,
                                           String basePath, String dataset) {
        return watch(spark, new Config(endpoint, queryName, basePath, dataset, false));
    }

    /**
     * Registers the listener with an explicit dataset alias and checkpoint policy.
     * A new execution of the named query starts a fresh reporting run.
     * @param spark session that owns the query
     * @param config selection and reporting policy
     * @return registration that can be closed while the query continues
     */
    public static LakewatchHudiSpark watch(SparkSession spark, Config config) {
        var listener = new LakewatchHudiSpark(spark, config);
        spark.streams().addListener(listener);
        return listener;
    }

    private final SparkSession spark;
    private final Config config;
    private final ReportTransport transport;
    private final ThreadPoolExecutor worker = new ThreadPoolExecutor(
            1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(128), task -> {
                var t = new Thread(task, "lakewatch-hudi-spark");
                t.setDaemon(true);
                return t;
            });
    private volatile Run run;

    private LakewatchHudiSpark(SparkSession spark, Config config) {
        this.spark = spark;
        this.config = config;
        this.transport = new ReportTransport(config.endpoint(), HudiSparkReports.JSON::writeValueAsBytes);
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
                !source.description().startsWith("org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV2@")) return;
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
        final HudiSparkReports reports;
        HoodieTableMetaClient client;
        long lastBatch = -1;

        Run(UUID id, long started) {
            this.id = id;
            reports = new HudiSparkReports(config, started, transport);
        }

        void report(long batch, String start, String end, long time, Map<String, Object> metrics) {
            if (batch <= lastBatch) return;
            try {
                String offset = HudiSparkReports.offset(end);
                if (offset == null || offset.equals(HudiSparkReports.offset(start))) return;
                if (client == null) {
                    var conf = new HadoopStorageConfiguration(spark.sparkContext().hadoopConfiguration());
                    client = HoodieTableMetaClient.builder().setConf(conf).setBasePath(config.basePath()).build();
                }
                reports.advance(HudiTimeline.read(client), offset, time, metrics);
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
