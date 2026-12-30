package io.transductive.lakecursor;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.DataStreamReader;

/**
 * Observes one named Structured Streaming query with a single incremental Iceberg source on main.
 * Configure the native reader first. The returned DataFrame, writer, query and checkpoint
 * remain Spark's. Use the same unique name at registration and on the writer.
 * <pre>{@code
 * String name = "orders-rollup";
 * var orders = LakecursorSpark.watch(
 *         spark.readStream().format("iceberg"), endpoint, name).load("prod.sales.orders");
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
public final class LakecursorSpark extends SparkObserver {

    /**
     * Observes one load with processing-only reporting. Use a catalog identifier as the load argument.
     * @param reader native Spark reader configured for Iceberg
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
     * @param dataset public alias shared with other readers, or null for the catalog identifier
     * @param reportCheckpoints true when the query uses durable checkpoint storage
     * @return a handle whose load method returns the original Spark DataFrame
     */
    public static WatchedStream watch(DataStreamReader reader, String endpoint, String queryName,
                                      String dataset, boolean reportCheckpoints) {
        return new WatchedStream(reader, (spark, source) -> {
            if (dataset == null && !ReaderNames.catalogName(source)) {
                throw new IllegalArgumentException("Use a catalog identifier or supply a public dataset alias");
            }
            var config = new Config(endpoint, queryName, source, dataset == null ? source : dataset, reportCheckpoints);
            var listener = new LakecursorSpark(spark, config, true);
            listener.register(spark);
            return listener::close;
        });
    }

    /**
     * Driver-side query selection and reporting settings.
     * Configure authentication and an optional forward proxy in the driver environment.
     * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
     * @param queryName unique name passed to the streaming writer
     * @param table catalog identifier resolved by the same Spark session as the query
     * @param dataset stable Lakecursor label, shared with other readers of this table
     * @param reportCheckpoints true only when the application uses durable checkpoint storage
     */
    public record Config(String endpoint, String queryName, String table, String dataset,
                         boolean reportCheckpoints) {
        /**
         * Creates a validated configuration.
         * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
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
     * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
     * @param queryName stable name of the query to observe
     * @param table catalog identifier of the Iceberg source
     * @return registration to close after the query finishes
     */
    public static LakecursorSpark watch(SparkSession spark, String endpoint, String queryName, String table) {
        return watch(spark, new Config(endpoint, queryName, table, table, false));
    }

    /**
     * Registers the listener with an explicit dataset alias and checkpoint policy.
     * A new execution of the named query starts a fresh reporting run.
     * @param spark session that owns the query
     * @param config selection and reporting policy
     * @return registration that can be closed while the query continues
     */
    public static LakecursorSpark watch(SparkSession spark, Config config) {
        var listener = new LakecursorSpark(spark, config, false);
        listener.register(spark);
        return listener;
    }

    private LakecursorSpark(SparkSession spark, Config config, boolean singleRun) {
        super(config.queryName(), singleRun, IcebergSparkAdapter.SOURCE,
                new ReportTransport(config.endpoint(), SparkReports.JSON::writeValueAsBytes),
                (started, transport) -> new IcebergSparkAdapter(spark, config, started, transport));
    }
}
