package io.transductive.lakecursor;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/** A bounded, ordered worker. Its termination owns the transport lifetime. */
final class OrderedReporter implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(OrderedReporter.class.getName());
    private final ThreadPoolExecutor executor;

    @FunctionalInterface
    interface Delivery { void run() throws Exception; }

    OrderedReporter(String name, AutoCloseable resource) {
        this(name, resource, 128);
    }

    OrderedReporter(String name, AutoCloseable resource, int capacity) {
        executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(capacity), task -> {
                    var thread = new Thread(task, name);
                    thread.setDaemon(true);
                    return thread;
                }) {
            @Override protected void terminated() {
                try {
                    resource.close();
                } catch (Exception | LinkageError failure) {
                    LOG.warning("Lakecursor transport close failed (" + failure.getClass().getSimpleName() + ")");
                }
            }
        };
    }

    boolean submit(Delivery delivery) {
        return submit(delivery, () -> {});
    }

    boolean submit(Delivery delivery, Runnable onFailure) {
        try {
            executor.execute(() -> {
                try {
                    delivery.run();
                } catch (Exception | LinkageError failure) {
                    onFailure.run();
                    // Engine exceptions can include credentials or table paths.
                    LOG.warning("Lakecursor report delivery failed (" + failure.getClass().getSimpleName() + ")");
                }
            });
            return true;
        } catch (RejectedExecutionException dropped) {
            onFailure.run();
            if (!executor.isShutdown()) LOG.warning("Lakecursor reporting queue full");
            return false;
        }
    }

    boolean isShutdown() { return executor.isShutdown(); }

    void shutdown() { executor.shutdown(); }

    @Override public void close() {
        shutdown();
        try {
            if (!executor.awaitTermination(3, TimeUnit.SECONDS)) executor.shutdownNow();
        } catch (InterruptedException interrupted) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
