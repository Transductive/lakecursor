package io.transductive.lakecursor;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Source;
import org.apache.iceberg.flink.source.enumerator.IcebergEnumeratorState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.*;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.StreamingStartingStrategy;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.Map;

/** Synthetic rows, real local Iceberg table, commits and streaming connector. */
final class MockIcebergSource {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "batch_id", Types.LongType.get()),
            Types.NestedField.required(2, "part", Types.IntegerType.get()));
    static final int FILES = 6;
    private final String location;
    private final Table table;
    private final TableLoader loader;
    private long batch;

    MockIcebergSource(Path dir) {
        location = dir.resolve("table").toUri().toString();
        loader = TableLoader.fromHadoopTable(location);
        table = new HadoopTables(new Configuration()).create(SCHEMA,
                PartitionSpec.unpartitioned(), Map.of("format-version", "2"), location);
    }

    MockIcebergSource(Map<String, String> options) {
        var catalog = CatalogLoader.custom("local", options, new Configuration(), options.get("catalog-impl"));
        var id = TableIdentifier.of("db", "table");
        // Only the fixture initializes the schema. Reader connections just load the pointer.
        var init = new java.util.HashMap<>(options);
        init.put("jdbc.init-catalog-tables", "true");
        var writer = CatalogLoader.custom("local", init, new Configuration(), init.get("catalog-impl"));
        table = writer.loadCatalog().createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                Map.of("format-version", "2"));
        location = table.location();
        loader = TableLoader.fromCatalog(catalog, id);
    }

    String dataset() { return "iceberg." + table.uuid(); }

    String append() throws IOException {
        batch++;
        var append = table.newAppend();
        for (int i = 0; i < FILES; i++) append.appendFile(writeFile(i));
        append.commit();
        return Long.toString(table.currentSnapshot().snapshotId());
    }

    private DataFile writeFile(int index) throws IOException {
        var file = table.io().newOutputFile(location + "/data/" + batch + "-" + index + ".avro");
        try (var writer = new GenericAppenderFactory(SCHEMA).newAppender(file, FileFormat.AVRO)) {
            for (int part = 0; part < 2; part++) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("batch_id", batch);
                row.setField("part", index * 2 + part);
                writer.add(row);
            }
        }
        return DataFiles.builder(table.spec()).withPath(file.location())
                .withFormat(FileFormat.AVRO).withFileSizeInBytes(file.toInputFile().getLength())
                .withRecordCount(2).build();
    }

    IcebergSource<RowData> source() {
        return source(location);
    }

    IcebergSource<RowData> catchUpSource() {
        // Keep each poll small even when the branch has a large backlog.
        return builder(loader.clone()).set("max-planning-snapshot-count", "1").build();
    }

    static IcebergSource<RowData> source(String location) {
        return builder(location).build();
    }

    IcebergSource<RowData> limitedSource(String branch) {
        table.manageSnapshots().createBranch(branch, table.currentSnapshot().snapshotId()).commit();
        return builder(location).branch(branch).set("max-planning-snapshot-count", "1")
                .monitorInterval(Duration.ofSeconds(2)).build();
    }

    private static IcebergSource.Builder<RowData> builder(String location) {
        return builder(TableLoader.fromHadoopTable(location));
    }

    private static IcebergSource.Builder<RowData> builder(TableLoader loader) {
        return IcebergSource.forRowData()
                .tableLoader(loader)
                .streaming(true)
                .streamingStartingStrategy(StreamingStartingStrategy.INCREMENTAL_FROM_EARLIEST_SNAPSHOT)
                // Keep tiny files in separate splits. Use the default Iceberg assigner.
                .splitSize(1_048_576L)
                .splitOpenFileCost(1_048_576L)
                .monitorInterval(Duration.ofMillis(300));
    }

    static void deploy(StreamExecutionEnvironment env,
                       Source<RowData, IcebergSourceSplit, IcebergEnumeratorState> source) {
        deploy(env, source, null);
    }

    static void deploy(StreamExecutionEnvironment env,
                       Source<RowData, IcebergSourceSplit, IcebergEnumeratorState> source, Path audit) {
        env.fromSource(source, WatermarkStrategy.noWatermarks(),
                        "MockIcebergSource", InternalTypeInfo.of(FlinkSchemaUtil.convert(SCHEMA)))
                .uid("iceberg").addSink(new SlowPrint(audit)).uid("print");
    }

    // Test-only backpressure in the chained print sink makes simultaneous work visible.
    // The source wrapper does not receive any of these rows.
    private static final class SlowPrint extends PrintSinkFunction<RowData> {
        private final String audit;
        SlowPrint(Path audit) {
            super("MockIcebergSource", false);
            this.audit = audit == null ? null : audit.toString();
        }
        @Override public void invoke(RowData row) {
            try {
                // The restore test uses exclusive creation so a duplicate row fails the job.
                if (audit != null) Files.createFile(Path.of(audit, row.getLong(0) + "-" + row.getInt(1)));
                int worker = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
                Thread.sleep(worker == 0 ? 620 : 260);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            super.invoke(row);
        }
    }
}
