package io.transductive.lakecursor;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.DataStreamReader;

/**
 * Observes a single Delta Lake change feed on the Spark driver. Set the source options
 * on the native reader and give the writer the same unique query name.
 * <pre>{@code
 * var orders = LakecursorDeltaSpark.watch(
 *     spark.readStream().format("delta").option("readChangeFeed", "true"),
 *     endpoint, "orders-rollup").load(path);
 * var query = orders.writeStream().queryName("orders-rollup").format("parquet")
 *     .option("path", output).option("checkpointLocation", checkpoint).start();
 * query.awaitTermination();
 * }</pre>
 * The position is the last complete Delta version covered by a committed micro-batch.
 * It can include commits with no change rows. The observer never reads rows or modifies
 * Spark's query, output schema or checkpoint.
 * @serial exclude
 */
public final class LakecursorDeltaSpark extends SparkObserver {
    /**
     * Watch one load, using Delta's table ID as the dataset and reporting processing only.
     * @param reader native Delta reader with readChangeFeed enabled
     * @param endpoint Lakecursor endpoint
     * @param queryName unique streaming writer name
     * @return single-use handle that detaches when the query ends
     */
    public static WatchedStream watch(DataStreamReader reader, String endpoint, String queryName) {
        return watch(reader, endpoint, queryName, null, false);
    }

    /**
     * Watch one path-based change feed. Close the handle if starting the query fails.
     * @param reader configured Spark reader
     * @param endpoint Lakecursor endpoint
     * @param queryName unique streaming writer name
     * @param dataset stable public table alias, or null for Delta's table ID
     * @param reportCheckpoints true when using durable Spark checkpoint storage
     * @return handle whose load method returns Spark's original DataFrame
     */
    public static WatchedStream watch(DataStreamReader reader, String endpoint, String queryName,
                                      String dataset, boolean reportCheckpoints) {
        return new WatchedStream(reader, (spark, path) -> {
            var config = new Config(endpoint, queryName, path, dataset, reportCheckpoints);
            var listener = new LakecursorDeltaSpark(spark, config, true);
            listener.register(spark);
            return listener::close;
        });
    }

    /**
     * Driver registration for a named, single-source Delta stream.
     * @param endpoint HTTP(S) endpoint or grpc(s) with the optional transport
     * @param queryName streaming writer name
     * @param basePath table path used by the stream, never included in reports
     * @param dataset stable public alias unique to this table, or null for Delta's ID
     * @param reportCheckpoints whether to report durable positions
     */
    public record Config(String endpoint, String queryName, String basePath, String dataset,
                         boolean reportCheckpoints) {
        /**
         * Validate the registration before attaching to Spark.
         * @param endpoint Lakecursor reporting endpoint
         * @param queryName unique streaming query name
         * @param basePath source Delta table root
         * @param dataset public alias or null to use the table ID
         * @param reportCheckpoints true for a durable checkpoint
         */
        public Config {
            ReportTransport.endpoint(endpoint);
            if (queryName.isBlank() || basePath.isBlank() || (dataset != null && dataset.isBlank())) {
                throw new IllegalArgumentException("Expected a query name, Delta table path and optional dataset alias");
            }
        }
    }

    /**
     * Register a processing-only listener for an existing Delta change feed.
     * @param spark session that owns the query
     * @param endpoint Lakecursor reporting endpoint
     * @param queryName unique streaming writer name
     * @param basePath Delta table path
     * @param dataset public table alias or null for the Delta table ID
     * @return listener to close when done
     */
    public static LakecursorDeltaSpark watch(SparkSession spark, String endpoint, String queryName,
                                            String basePath, String dataset) {
        return watch(spark, new Config(endpoint, queryName, basePath, dataset, false));
    }

    /**
     * Register before starting an existing writer. Repeated executions start fresh reporting runs.
     * @param spark session that owns the query
     * @param config query and table identity
     * @return listener to close when done
     */
    public static LakecursorDeltaSpark watch(SparkSession spark, Config config) {
        var listener = new LakecursorDeltaSpark(spark, config, false);
        listener.register(spark);
        return listener;
    }

    private LakecursorDeltaSpark(SparkSession spark, Config config, boolean singleRun) {
        super(config.queryName(), singleRun, "DeltaSource[",
                new ReportTransport(config.endpoint(), DeltaSparkAdapter.JSON::writeValueAsBytes),
                (started, transport) -> new DeltaSparkAdapter(spark, config, started, transport));
    }
}
