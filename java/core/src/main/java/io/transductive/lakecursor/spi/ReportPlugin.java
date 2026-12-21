package io.transductive.lakecursor.spi;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.Map;

/**
 * Internal boundary between the thin readers and the optional binary transport.
 * Only JDK types may cross this boundary.
 * @hidden
 */
public interface ReportPlugin extends AutoCloseable {
    byte[] encode(Map<String, Object> fields);
    void connect(URI uri, String authorization, InetSocketAddress proxy) throws IOException;
    boolean send(Map<String, Object> fields, long maxBytes) throws IOException;
    @Override void close();
}
