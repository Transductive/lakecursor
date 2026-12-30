package io.transductive.lakecursor;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.DataStreamReader;

/**
 * Observes one named Structured Streaming query with a single Hudi V2 source.
 * Configure the native reader first. The returned DataFrame, writer, query and checkpoint
 * remain Spark's. Use the same unique name at registration and on the writer.
 * <pre>{@code
 * String name = "orders-rollup";
 * var orders = LakecursorHudiSpark.watch(
 *         spark.readStream().format("hudi"), endpoint, name).load(path);
 * var query = orders.writeStream().queryName(name)
 *         .format("parquet").option("path", outputPath)
 *         .option("checkpointLocation", checkpointPath).start();
 * query.awaitTermination();
 * }</pre>
 * <p>The driver reports advancing batches on a bounded background queue.
 * The reader overload detaches after one run. The SparkSession overload is
 * for applications that manage listener registration and removal themselves.
 * @serial exclude
 */
public final class LakecursorHudiSpark extends SparkObserver {

    /**
     * Observes one load with processing-only reporting. Hudi table metadata supplies the public name.
     * @param reader native Spark reader configured for Hudi
     * @param endpoint Lakecursor server address
     * @param queryName stable name passed to the streaming writer
     * @return a single-use load handle that detaches when the named query terminates
     */
    public static WatchedStream watch(DataStreamReader reader, String endpoint, String queryName) {
        return watch(reader, endpoint, queryName, null, false);
    }

    /**
     * Observes one load with an optional alias and checkpoint policy.
     * @param reader native Spark reader with format and options already set
     * @param endpoint Lakecursor server address
     * @param queryName stable name passed to the streaming writer
     * @param dataset public alias shared with other readers, or null for Hudi database and table
     * @param reportCheckpoints true when the query uses durable checkpoint storage
     * @return a handle whose load method returns the original Spark DataFrame
     */
    public static WatchedStream watch(DataStreamReader reader, String endpoint, String queryName,
                                      String dataset, boolean reportCheckpoints) {
        return new WatchedStream(reader, (spark, source) -> {
            var config = new Config(endpoint, queryName, source, dataset, reportCheckpoints);
            var listener = new LakecursorHudiSpark(spark, config, true);
            listener.register(spark);
            return listener::close;
        });
    }

    /**
     * Driver-side query selection and reporting settings.
     * Configure authentication and an optional forward proxy in the driver environment.
     * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
     * @param queryName unique name passed to the streaming writer
     * @param basePath Hudi table root passed to the streaming reader, never sent to Lakecursor
     * @param dataset stable public label, or null to read the name from Hudi metadata
     * @param reportCheckpoints true only when the application uses durable checkpoint storage
     */
    public record Config(String endpoint, String queryName, String basePath, String dataset,
                         boolean reportCheckpoints) {
        /**
         * Creates a validated configuration.
         * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
         * @param queryName streaming writer name
         * @param basePath Hudi table root
         * @param dataset shared table label or null for automatic discovery
         * @param reportCheckpoints whether durable commits are reported
         * @throws IllegalArgumentException for invalid endpoints or blank identifiers
         */
        public Config {
            ReportTransport.endpoint(endpoint);
            if (queryName.isBlank() || basePath.isBlank() || (dataset != null && dataset.isBlank())) {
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
    public static LakecursorHudiSpark watch(SparkSession spark, String endpoint, String queryName,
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
    public static LakecursorHudiSpark watch(SparkSession spark, Config config) {
        var listener = new LakecursorHudiSpark(spark, config, false);
        listener.register(spark);
        return listener;
    }

    private LakecursorHudiSpark(SparkSession spark, Config config, boolean singleRun) {
        super(config.queryName(), singleRun, HudiSparkAdapter.SOURCE,
                new ReportTransport(config.endpoint(), HudiSparkReports.JSON::writeValueAsBytes),
                (started, transport) -> new HudiSparkAdapter(spark, config, started, transport));
    }
}
