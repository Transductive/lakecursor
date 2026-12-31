package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.Source;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.flink.source.enumerator.IcebergEnumeratorState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Also runs in a JVM with the Lakecursor artifact physically absent. */
public final class PlainIcebergJob {
    public static void main(String[] args) throws Exception {
        if (PlainIcebergJob.class.getClassLoader()
                .getResource("io/transductive/lakecursor/LakecursorIceberg.class") != null) {
            throw new AssertionError("Lakecursor is on the plain job classpath");
        }
        Path dir = Path.of(args[0]);
        var source = MockIcebergSource.source(dir.resolve("table").toUri().toString());
        run(source, dir, Integer.parseInt(args[1]), Integer.parseInt(args[2]));
    }

    static void run(Source<RowData, IcebergSourceSplit, IcebergEnumeratorState> source,
                    Path dir, int parallelism, int target) throws Exception {
        Path rows = dir.resolve("rows");
        Path previous = dir.resolve("savepoint.txt");
        var config = new Configuration().set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        if (Files.exists(previous)) {
            SavepointRestoreSettings.toConfiguration(
                    SavepointRestoreSettings.forPath(Files.readString(previous)), config);
        }
        var env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, config);
        env.setParallelism(parallelism);
        env.enableCheckpointing(1000);
        MockIcebergSource.deploy(env, source, rows);
        var job = env.executeAsync("Iceberg restore test");
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(40).toNanos();
            while (true) {
                if (job.getJobStatus().get(5, TimeUnit.SECONDS).isTerminalState()) {
                    job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
                    throw new AssertionError("Source terminated early");
                }
                try (var files = Files.list(rows)) {
                    if (files.count() >= target) break;
                }
                if (System.nanoTime() > deadline) throw new AssertionError("Reader failed to reach " + target);
                Thread.sleep(60);
            }
            String point = job.stopWithSavepoint(false, dir.resolve("savepoints").toUri().toString(),
                    SavepointFormatType.CANONICAL).get(30, TimeUnit.SECONDS);
            // Let the old job finish before counting callbacks from the restored job.
            // A savepoint path alone does not establish that the observer has closed.
            job.getJobExecutionResult().get(30, TimeUnit.SECONDS);
            Files.writeString(previous, point);
        } catch (Throwable failure) {
            try { job.cancel(); } catch (Exception ignored) {}
            throw failure;
        }
    }
}
