package io.transductive.lakewatch;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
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
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.StreamingStartingStrategy;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;

import java.io.IOException;
import java.nio.file.Path;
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
    private long batch;

    MockIcebergSource(Path dir) {
        location = dir.resolve("table").toUri().toString();
        table = new HadoopTables(new Configuration()).create(SCHEMA,
                PartitionSpec.unpartitioned(), Map.of("format-version", "2"), location);
    }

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

    void deploy(StreamExecutionEnvironment env, LakewatchClient.Config config) {
        var iceberg = IcebergSource.forRowData()
                .tableLoader(TableLoader.fromHadoopTable(location))
                .streaming(true)
                .streamingStartingStrategy(StreamingStartingStrategy.INCREMENTAL_FROM_EARLIEST_SNAPSHOT)
                // Keep tiny files in separate splits. Use the default Iceberg assigner.
                .splitSize(1_048_576L)
                .splitOpenFileCost(1_048_576L)
                .monitorInterval(Duration.ofMillis(300))
                .build();
        env.fromSource(LakewatchIceberg.wrap(iceberg, config), WatermarkStrategy.noWatermarks(),
                        "MockIcebergSource", InternalTypeInfo.of(FlinkSchemaUtil.convert(SCHEMA)))
                .uid("iceberg").addSink(new SlowPrint()).uid("print");
    }

    // Test-only backpressure in the chained print sink makes simultaneous work visible.
    // The source wrapper does not receive any of these rows.
    private static final class SlowPrint extends PrintSinkFunction<RowData> {
        SlowPrint() { super("MockIcebergSource", false); }
        @Override public void invoke(RowData row) {
            try {
                int worker = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
                Thread.sleep(worker == 0 ? 620 : 260);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            super.invoke(row);
        }
    }
}
