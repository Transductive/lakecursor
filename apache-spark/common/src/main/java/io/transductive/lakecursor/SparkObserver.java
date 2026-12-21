package io.transductive.lakecursor;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQueryListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

/** A single ordered reporting queue per registration. Each query run owns its offsets. */
class SparkObserver extends StreamingQueryListener implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(SparkObserver.class);

    @FunctionalInterface
    interface BatchAdapter {
        /** Return true only after accepting the offset. A failed batch can be retried. */
        boolean advance(String start, String end, long time, Map<String, Object> metrics) throws Exception;
    }

    private SparkSession spark;
    private final String queryName;
    private final boolean singleRun;
    private final String sourcePrefix;
    private final ReportTransport transport;
    private final BiFunction<Long, ReportTransport, BatchAdapter> factory;
    private final ThreadPoolExecutor worker;
    private volatile Run run;

    SparkObserver(String queryName, boolean singleRun, String sourcePrefix,
                  ReportTransport transport, BiFunction<Long, ReportTransport, BatchAdapter> factory) {
        this.queryName = queryName;
        this.singleRun = singleRun;
        this.sourcePrefix = sourcePrefix;
        this.transport = transport;
        this.factory = factory;
        worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(128), task -> {
            var t = new Thread(task, "lakecursor-spark");
            t.setDaemon(true);
            return t;
        }) {
            @Override protected void terminated() { transport.close(); }
        };
    }

    final void register(SparkSession spark) {
        this.spark = spark;
        try {
            spark.streams().addListener(this);
        } catch (RuntimeException | LinkageError failure) {
            worker.shutdown();
            LOG.warn("Lakecursor listener registration unavailable ({})", failure.getClass().getSimpleName());
        }
    }

    @Override public synchronized void onQueryStarted(QueryStartedEvent event) {
        if (worker.isShutdown() || (singleRun && run != null) || !queryName.equals(event.name())) return;
        run = null;
        try {
            run = new Run(event.runId(), Instant.parse(event.timestamp()).toEpochMilli());
        } catch (RuntimeException | LinkageError failure) {
            LOG.warn("Lakecursor could not identify the Spark run ({})", failure.getClass().getSimpleName());
        }
    }

    @Override public void onQueryProgress(QueryProgressEvent event) {
        try {
            var current = run;
            var progress = event.progress();
            if (current == null || !current.id.equals(progress.runId())) return;
            var sources = progress.sources();
            if (sources.length != 1) return;
            var source = sources[0];
            if (source.description() == null || !source.description().startsWith(sourcePrefix)) return;
            String start = source.startOffset(), end = source.endOffset();
            if (end == null || end.equals(start)) return;
            long batch = progress.batchId();
            long time = System.currentTimeMillis();
            Map<String, Object> metrics = new LinkedHashMap<>();
            metrics.put("batch_id", batch);
            if (source.numInputRows() >= 0) metrics.put("input_rows", source.numInputRows());
            if (progress.batchDuration() >= 0) metrics.put("duration_ms", progress.batchDuration());
            addRate(metrics, "input_rows_per_second", source.inputRowsPerSecond());
            addRate(metrics, "processed_rows_per_second", source.processedRowsPerSecond());
            worker.execute(() -> current.report(batch, start, end, time, metrics));
        } catch (RejectedExecutionException dropped) {
            if (!worker.isShutdown()) LOG.warn("Lakecursor queue full, skipped Spark batch");
        } catch (RuntimeException | LinkageError failure) {
            LOG.warn("Lakecursor skipped Spark progress ({})", failure.getClass().getSimpleName());
        }
    }

    private static void addRate(Map<String, Object> fields, String key, double n) {
        if (Double.isFinite(n) && n >= 0) fields.put(key, n);
    }

    @Override public synchronized void onQueryTerminated(QueryTerminatedEvent event) {
        if (run == null || !run.id.equals(event.runId())) return;
        run = null;
        if (singleRun) detach();
    }

    // Created on the listener thread. Only the reporting worker touches the adapter and batch cursor.
    private final class Run {
        private final UUID id;
        private final long started;
        private BatchAdapter adapter;
        private long lastBatch = -1;

        Run(UUID id, long started) {
            this.id = id;
            this.started = started;
        }

        void report(long batch, String start, String end, long time, Map<String, Object> metrics) {
            if (batch <= lastBatch) return;
            try {
                if (adapter == null) adapter = factory.apply(started, transport);
                if (adapter.advance(start, end, time, metrics)) lastBatch = batch;
            } catch (Exception | LinkageError failure) {
                // Offset JSON and catalog paths can contain credentials.
                LOG.warn("Lakecursor skipped Spark batch {} ({})", batch, failure.getClass().getSimpleName());
            }
        }
    }

    private synchronized void detach() {
        if (worker.isShutdown()) return;
        run = null;
        try {
            if (spark != null) spark.streams().removeListener(this);
        } catch (RuntimeException | LinkageError failure) {
            LOG.warn("Lakecursor listener removal failed ({})", failure.getClass().getSimpleName());
        } finally {
            worker.shutdown();
        }
    }

    /** Detaches the listener and allows pending reports up to three seconds to drain. */
    @Override public void close() {
        detach();
        try {
            if (!worker.awaitTermination(3, TimeUnit.SECONDS)) worker.shutdownNow();
        } catch (InterruptedException interrupted) {
            worker.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
