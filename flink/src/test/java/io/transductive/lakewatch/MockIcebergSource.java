package io.transductive.lakewatch;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.*;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.StreamingStartingStrategy;
import org.apache.iceberg.flink.source.split.SplitComparators;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/** Synthetic rows, real local Iceberg table, commits and streaming connector. */
final class MockIcebergSource {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "batch_id", Types.LongType.get()),
            Types.NestedField.required(2, "part", Types.IntegerType.get()));
    private static final String BATCH = "lakewatch.batch";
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
        var file = table.io().newOutputFile(location + "/data/batch-" + batch + ".avro");
        try (var writer = new GenericAppenderFactory(SCHEMA).newAppender(file, FileFormat.AVRO)) {
            for (int part = 0; part < 2; part++) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("batch_id", batch);
                row.setField("part", part);
                writer.add(row);
            }
        }
        var data = DataFiles.builder(table.spec()).withPath(file.location())
                .withFormat(FileFormat.AVRO).withFileSizeInBytes(file.toInputFile().getLength())
                .withRecordCount(2).build();
        table.newAppend().set(BATCH, Long.toString(batch)).appendFile(data).commit();
        return Long.toString(table.currentSnapshot().snapshotId());
    }

    void deploy(StreamExecutionEnvironment env, LakewatchClient.Config config) {
        DataStream<RowData> input = IcebergSource.forRowData()
                .tableLoader(TableLoader.fromHadoopTable(location))
                .streaming(true)
                .streamingStartingStrategy(StreamingStartingStrategy.INCREMENTAL_FROM_EARLIEST_SNAPSHOT)
                // Keep tiny files in separate splits so the sequence comparator applies.
                .splitSize(1_048_576L)
                .splitOpenFileCost(1_048_576L)
                .splitComparator(SplitComparators.fileSequenceNumber())
                .monitorInterval(Duration.ofMillis(300))
                .buildStream(env);
        input.flatMap(new LakewatchFlink<>(config, new Observer(location)))
                .returns(input.getType()).name("Lakewatch").print("MockIcebergSource");
    }

    // The fixture guarantees one ordered, two-row file per snapshot and one reader.
    // The batch marker maps a row to its actual snapshot, even when discovery is ahead.
    private static final class Observer implements LakewatchFlink.Boundary<RowData> {
        private final String location;
        private transient Table table;
        private transient Map<Long, LakewatchClient.Snapshot> known;
        private long started;
        private long expectedBatch = 1;

        Observer(String location) {
            this.location = location;
        }

        @Override
        public LakewatchFlink.Completion onRecord(RowData row, LakewatchClient reader) throws Exception {
            long batch = row.getLong(0);
            if (batch != expectedBatch) throw new IllegalStateException("Unexpected batch " + batch);
            if (row.getInt(1) == 0) {
                if (table == null) {
                    table = new HadoopTables(new Configuration()).load(location);
                    known = new HashMap<>();
                }
                table.refresh();
                for (Snapshot s : table.snapshots()) {
                    var summary = s.summary();
                    long key = Long.parseLong(summary.get(BATCH));
                    if (known.containsKey(key)) continue;
                    var snapshot = new LakewatchClient.Snapshot(Long.toString(s.snapshotId()),
                            s.parentId() == null ? null : s.parentId().toString(),
                            s.timestampMillis(), s.operation(),
                            Long.valueOf(summary.get("added-files-size")),
                            Long.valueOf(summary.get("added-records")),
                            Long.valueOf(summary.get("added-data-files")));
                    known.put(key, snapshot);
                    reader.observed(snapshot, s.snapshotId() == table.currentSnapshot().snapshotId());
                }
                started = System.nanoTime();
                var next = known.get(batch + 1);
                reader.progress(known.get(batch).id(), next == null ? null : next.id());
                return null;
            }
            Thread.sleep(1250); // Make in-flight work visible in the live view.
            var snapshot = known.get(batch);
            expectedBatch++;
            return new LakewatchFlink.Completion(snapshot.id(), snapshot.bytes(), snapshot.records(),
                    Duration.ofNanos(System.nanoTime() - started).toMillis());
        }
    }
}
