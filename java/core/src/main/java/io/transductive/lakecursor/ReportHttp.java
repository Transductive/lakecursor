package io.transductive.lakecursor;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URI;
import java.util.Map;

/** Driver/coordinator only. No transport credentials in serializable job configuration. */
final class ReportHttp {
    private final URI base;
    private final Proxy proxy;
    private final String authorization;
    private boolean acceptsProtobuf;
    private boolean rejectedProtobuf;

    static URI base(String endpoint) {
        URI uri = URI.create(endpoint);
        if (uri.getHost() == null || !("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
                || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new IllegalArgumentException("Expected an HTTP(S) base URL without credentials, query or fragment");
        }
        return endpoint.endsWith("/") ? uri : URI.create(endpoint + "/");
    }

    ReportHttp(String endpoint) throws IOException {
        this(endpoint, System.getenv());
    }

    ReportHttp(String endpoint, Map<String, String> env) throws IOException {
        this(base(endpoint), ReportSettings.read(env));
    }

    ReportHttp(URI base, ReportSettings settings) {
        this.base = base;
        authorization = settings.authorization();
        proxy = settings.proxy() == null ? null : new Proxy(Proxy.Type.HTTP, settings.proxy());
    }

    private HttpURLConnection open(String path) throws IOException {
        if (Thread.currentThread().isInterrupted()) throw new InterruptedIOException();
        var url = base.resolve(path).toURL();
        var connection = (HttpURLConnection) (proxy == null ? url.openConnection() : url.openConnection(proxy));
        connection.setConnectTimeout(1000);
        connection.setReadTimeout(1500);
        connection.setInstanceFollowRedirects(false);
        if (authorization != null) connection.setRequestProperty("Authorization", authorization);
        return connection;
    }

    boolean acceptsProtobuf() { return acceptsProtobuf && !rejectedProtobuf; }

    int post(byte[] body) throws IOException { return post(body, false); }

    int post(byte[] body, boolean binary) throws IOException {
        var connection = open("api/v1/events");
        try {
            connection.setRequestMethod("POST");
            connection.setRequestProperty("Content-Type", binary ? "application/protobuf" : "application/json");
            connection.setDoOutput(true);
            connection.setFixedLengthStreamingMode(body.length);
            try (var out = connection.getOutputStream()) { out.write(body); }
            int status = connection.getResponseCode();
            if (binary && status == 415) rejectedProtobuf = true;
            if (status / 100 == 2) {
                var accepted = connection.getHeaderField("Accept-Post");
                acceptsProtobuf = accepted != null && java.util.Arrays.stream(accepted.split(","))
                        .anyMatch(type -> "application/protobuf".equalsIgnoreCase(type.trim()));
            }
            return status;
        } finally {
            connection.disconnect();
        }
    }

    byte[] overview() throws IOException {
        var connection = open("api/v1/overview");
        try (var input = connection.getInputStream()) {
            return input.readAllBytes();
        } finally {
            connection.disconnect();
        }
    }
}
