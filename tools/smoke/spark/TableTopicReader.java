package io.transductive.lakecursor;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.Trigger;

import java.util.HashSet;

/** Reads only the Iceberg table materialized by AutoMQ. */
final class TableTopicReader {
    private static final String NAME = "spark-table-orders";

    private TableTopicReader() {}

    static void run() throws Exception {
        try (var catalog = TableTopicScenario.catalog()) {
            var table = TableTopicScenario.table(catalog);
            var builder = SparkSession.builder().master("local[2]").appName(NAME)
                    .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
                    .config("spark.sql.catalog.topic_catalog", "org.apache.iceberg.spark.SparkCatalog")
                    .config("spark.sql.catalog.topic_catalog.type", "rest");
            TableTopicScenario.CATALOG.forEach((key, value) ->
                    builder.config("spark.sql.catalog.topic_catalog." + key, value));
            var spark = builder.getOrCreate();
            spark.sparkContext().setLogLevel("WARN");
            var output = TableTopicScenario.ROOT.resolve("spark-orders");
            try (var watched = LakecursorSpark.watch(spark.readStream().format("iceberg")
                    .option("streaming-max-files-per-micro-batch", "1"),
                    TableTopicScenario.ENDPOINT, NAME, table.location(), false)) {
                var query = watched.load(TableTopicScenario.TABLE).writeStream()
                        .queryName(NAME).format("parquet").option("path", output.toString())
                        .option("checkpointLocation", TableTopicScenario.ROOT.resolve("spark-table-checkpoint").toString())
                        .trigger(Trigger.ProcessingTime(500)).start();
                var deadline = TableTopicScenario.deadline();
                try {
                    while (!TableTopicScenario.complete() || query.status().isTriggerActive()) {
                        TableTopicScenario.checkDeadline(deadline);
                        TableTopicScenario.require(!query.awaitTermination(200), "Spark table reader terminated early");
                    }
                    query.stop();
                    TableTopicScenario.require(query.exception().isEmpty(), "Spark table reader failed");
                    var rows = spark.read().parquet(output.toString()).select("order_id", "amount").collectAsList();
                    var ids = new HashSet<Long>();
                    for (var row : rows) {
                        long id = row.getLong(0);
                        TableTopicScenario.verifyOrder(id, row.getInt(1));
                        TableTopicScenario.require(ids.add(id), "Duplicate Spark order " + id);
                    }
                    TableTopicScenario.require(ids.size() == TableTopicScenario.EXPECTED_RECORDS,
                            "Unexpected Spark row count: " + ids.size());
                    System.out.println(NAME + " verified " + ids.size() + " distinct orders from " + table.location());
                } finally {
                    if (query.isActive()) query.stop();
                }
            } finally {
                spark.stop();
            }
        }
    }
}
