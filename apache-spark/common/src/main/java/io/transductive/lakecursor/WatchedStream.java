package io.transductive.lakecursor;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.DataStreamReader;

import java.util.Objects;
import java.util.function.BiFunction;

/**
 * A single driver-side load. Set the source format and options on Spark's reader first.
 * The matching named query detaches the listener automatically when it terminates.
 * Keep this handle and close it if query startup fails or you abandon the DataFrame.
 */
public final class WatchedStream implements AutoCloseable {
    private final DataStreamReader reader;
    private final BiFunction<SparkSession, String, Runnable> register;
    private Runnable detach;
    private boolean used;

    WatchedStream(DataStreamReader reader, BiFunction<SparkSession, String, Runnable> register) {
        this.reader = Objects.requireNonNull(reader);
        this.register = register;
    }

    /**
     * Calls Spark's load once, then registers the listener on the returned DataFrame's session.
     * @param source Iceberg catalog identifier, Delta Lake path or Hudi table root
     * @return the exact streaming DataFrame Spark returned
     * @throws IllegalStateException if this handle has already loaded a stream or been closed
     */
    public synchronized Dataset<Row> load(String source) {
        if (used) throw new IllegalStateException("Create a fresh Lakecursor reader for each query");
        used = true;
        Dataset<Row> frame = reader.load(source);
        detach = register.apply(frame.sparkSession(), source);
        return frame;
    }

    /** Stops reporting without stopping the Spark query. Safe to call after termination. */
    @Override public synchronized void close() {
        used = true;
        if (detach != null) {
            detach.run();
            detach = null;
        }
    }
}
