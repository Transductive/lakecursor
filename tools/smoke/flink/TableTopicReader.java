package io.transductive.lakecursor;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.StreamingStartingStrategy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Reads only the Iceberg table materialized by AutoMQ. */
final class TableTopicReader {
    private static final String NAME = "flink-table-orders";

    private TableTopicReader() {}

    static void run() throws Exception {
        try (var catalog = TableTopicScenario.catalog()) {
            var table = TableTopicScenario.table(catalog);
            var loader = CatalogLoader.custom("topic_catalog", TableTopicScenario.CATALOG,
                    new org.apache.hadoop.conf.Configuration(), "org.apache.iceberg.rest.RESTCatalog");
            var source = IcebergSource.forRowData().tableLoader(TableLoader.fromCatalog(loader, TableTopicScenario.IDENTIFIER))
                    .streaming(true)
                    .streamingStartingStrategy(StreamingStartingStrategy.INCREMENTAL_FROM_EARLIEST_SNAPSHOT)
                    .monitorInterval(Duration.ofSeconds(1))
                    .set("max-planning-snapshot-count", "1").build();
            var watched = LakecursorIceberg.wrap(source, new LakecursorClient.Config(
                    TableTopicScenario.ENDPOINT, table.location(), NAME, "main"));
            var config = new Configuration().set(RestartStrategyOptions.RESTART_STRATEGY, "none");
            var env = StreamExecutionEnvironment.createLocalEnvironment(2, config);
            env.setParallelism(2);
            env.enableCheckpointing(1500);
            var output = Files.createDirectory(TableTopicScenario.ROOT.resolve("flink-orders"));
            int idIndex = table.schema().columns().indexOf(table.schema().findField("order_id"));
            int amountIndex = table.schema().columns().indexOf(table.schema().findField("amount"));
            env.fromSource(watched, WatermarkStrategy.noWatermarks(), NAME,
                            InternalTypeInfo.of(FlinkSchemaUtil.convert(table.schema())))
                    .uid("table-topic-source").addSink(new OrdersSink(output.toString(), idIndex, amountIndex))
                    .uid("table-topic-print");
            var job = env.executeAsync(NAME);
            var deadline = TableTopicScenario.deadline();
            try {
                while (!TableTopicScenario.complete() || count(output) < TableTopicScenario.EXPECTED_RECORDS) {
                    TableTopicScenario.checkDeadline(deadline);
                    if (job.getJobStatus().get(5, TimeUnit.SECONDS).isTerminalState()) {
                        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
                        throw new IllegalStateException("Flink table reader terminated before completion");
                    }
                    Thread.sleep(200);
                }
                TableTopicScenario.require(count(output) == TableTopicScenario.EXPECTED_RECORDS,
                        "Unexpected Flink row count");
                System.out.println(NAME + " verified " + count(output) + " distinct orders from " + table.location());
            } finally {
                job.cancel().get(20, TimeUnit.SECONDS);
            }
        }
    }

    private static long count(Path output) throws IOException {
        try (var rows = Files.list(output)) { return rows.count(); }
    }

    private static final class OrdersSink extends PrintSinkFunction<RowData> {
        private final String output;
        private final int idIndex;
        private final int amountIndex;

        OrdersSink(String output, int idIndex, int amountIndex) {
            super(NAME, false);
            this.output = output;
            this.idIndex = idIndex;
            this.amountIndex = amountIndex;
        }

        @Override public void invoke(RowData row) {
            long id = row.getLong(idIndex);
            TableTopicScenario.verifyOrder(id, row.getInt(amountIndex));
            try {
                // Exclusive creation gives the fixture an exact distinct-record check.
                Files.createFile(Path.of(output, Long.toString(id)));
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            super.invoke(row);
        }
    }
}
