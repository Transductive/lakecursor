package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceSplit;

import java.util.Collection;

/**
 * One connector binding per native enumerator. Only the selected Maven module
 * supplies an implementation. No adapter or tracker enters Flink state.
 */
interface SourceAdapter<S extends SourceSplit, C> extends AutoCloseable {
    /** Use the ID the worker will acknowledge after native split deserialization. */
    default String workerId(S split) { return split.splitId(); }

    Collection<String> pending(C restored);
    void discovered(Object result, SplitTracker tracker) throws Exception;

    /** Ignore unrelated events. An empty split request is significant on restore. */
    void acknowledge(SourceEvent event, int worker, SplitTracker tracker);
    void processed(SplitTracker.Progress progress);
    void progress(SplitTracker.Progress progress);
    void checkpoint(String revision);
    @Override void close();
}
