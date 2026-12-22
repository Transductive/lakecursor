package io.transductive.lakecursor;

import io.transductive.lakecursor.spi.ReportPlugin;

import java.io.IOException;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;

/** One ordered sender per registration. Only the reporting thread opens connections. */
final class ReportTransport implements AutoCloseable {
    interface JsonEncoder { byte[] encode(Object value) throws IOException; }
    interface Splits { Map<String, Object> fields(boolean workers); }

    private final URI uri;
    private final JsonEncoder json;
    private ReportHttp http;
    private ReportPlugin plugin;
    private boolean connected;
    private boolean closed;
    private long maxReportBytes;

    static URI endpoint(String address) {
        if (address.startsWith("http://") || address.startsWith("https://")) return ReportHttp.base(address);
        boolean bare = !address.contains("://");
        URI uri = URI.create(bare ? "http://" + address : address);
        boolean tls = "grpcs".equals(uri.getScheme());
        if ((!bare && !tls && !"grpc".equals(uri.getScheme())) || uri.getHost() == null
                || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                || !uri.getRawPath().matches("/?") || uri.getPort() == 0 || uri.getPort() > 65535
                || uri.getRawAuthority().endsWith(":")) {
            throw new IllegalArgumentException("Expected a gRPC host without credentials or path, or an HTTP(S) URL");
        }
        if (bare) return ReportHttp.base("http://" + uri.getHost() + ":" + (uri.getPort() == -1 ? 7878 : uri.getPort()));
        if (uri.getPort() != -1) return uri;
        return URI.create(uri.getScheme() + "://" + uri.getHost() + (tls ? ":443" : ":50051"));
    }

    ReportTransport(String address, JsonEncoder json) {
        this.uri = endpoint(address);
        this.json = json;
    }

    private synchronized void open() throws IOException {
        if (closed) throw new IOException("Lakecursor sender closed");
        if (connected) return;
        var settings = ReportSettings.read(System.getenv());
        maxReportBytes = settings.maxReportBytes();
        boolean useHttp = uri.getScheme().startsWith("http");
        try {
            plugin = ServiceLoader.load(ReportPlugin.class, ReportTransport.class.getClassLoader())
                    .findFirst().orElse(null);
        } catch (ServiceConfigurationError | LinkageError failure) {
            if (!useHttp) throw new IOException("Unable to load lakecursor-grpc", failure);
        }
        if (useHttp) {
            http = new ReportHttp(uri, settings);
        } else {
            if (plugin == null) throw new IOException("A grpc(s) endpoint requires the lakecursor-grpc JAR");
            plugin.connect(uri, settings.authorization(), settings.proxy());
        }
        connected = true;
    }

    void send(ReaderReport report) throws IOException {
        send(report.fields());
    }

    void send(Map<String, Object> fields) throws IOException {
        open();
        if (fields.get("split_progress") instanceof Splits splits) {
            var report = new LinkedHashMap<>(fields);
            var full = splits.fields(true);
            report.put("split_progress", full);
            if (deliver(report)) return;
            // Only a size rejection permits a smaller report under the same event ID.
            if (!((List<?>) full.get("workers")).isEmpty()) {
                report.put("split_progress", splits.fields(false));
                if (deliver(report)) return;
            }
        } else if (deliver(fields)) return;
        throw new IOException("Lakecursor report exceeds server limit");
    }

    // Retry a transport failure once in order, retaining the exact message and event ID.
    private boolean deliver(Map<String, Object> fields) throws IOException {
        if (http == null) return plugin.send(fields, maxReportBytes);
        boolean binary = plugin != null && http.acceptsProtobuf();
        int status = post(binary ? plugin.encode(fields) : json.encode(fields), binary);
        // A proxy may route us to an older server. Only a definite format rejection
        // allows switching encodings mid-report. Keep the event ID and endpoint.
        if (binary && status == 415) status = post(json.encode(fields), false);
        if (status == 413) return false;
        if (status / 100 != 2) throw new IOException("Lakecursor HTTP " + status);
        return true;
    }

    private int post(byte[] body, boolean binary) throws IOException {
        if (body.length > maxReportBytes) return 413;
        int status;
        try {
            status = http.post(body, binary);
        } catch (IOException failure) {
            if (Thread.currentThread().isInterrupted()) throw failure;
            return http.post(body, binary);
        }
        if ((status == 503 || status == 429) && !Thread.currentThread().isInterrupted()) {
            return http.post(body, binary);
        }
        return status;
    }

    @Override public synchronized void close() {
        closed = true;
        if (plugin != null) plugin.close();
    }
}
