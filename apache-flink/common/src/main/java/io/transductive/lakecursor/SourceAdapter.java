package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.SourceEvent;

import java.util.Collection;

/**
 * One connector binding per native enumerator. Only the selected Maven module
 * supplies an implementation. No adapter or tracker enters Flink state.
 */
interface SourceAdapter<C> extends AutoCloseable {
    Collection<String> pending(C restored);
    void discovered(Object result, SplitTracker tracker) throws Exception;

    /** Ignore unrelated events. An empty split request is significant on restore. */
    void acknowledge(SourceEvent event, int worker, SplitTracker tracker);
    void processed(SplitTracker.Progress progress);
    void progress(SplitTracker.Progress progress);
    void checkpoint(String revision);
    @Override void close();
}
