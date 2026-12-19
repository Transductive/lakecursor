package io.transductive.lakewatch;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Map;

/** Driver/coordinator only. No transport credentials in serializable job configuration. */
final class ReportHttp {
    private final URI base;
    private final Proxy proxy;
    private final String authorization;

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
        base = base(endpoint);
        String user = env.get("LAKEWATCH_BASIC_USER");
        String password = env.get("LAKEWATCH_BASIC_PASSWORD");
        String file = env.get("LAKEWATCH_BASIC_PASSWORD_FILE");
        if (file != null) {
            if (password != null) throw new IOException("Choose one Basic password source");
            password = Files.readString(Path.of(file)).replaceFirst("[\\r\\n]+\\z", "");
        }
        if (user == null && password == null) {
            authorization = null;
        } else {
            if (user == null || user.isBlank() || user.contains(":") || password == null || password.isBlank()
                    || (user + password).chars().anyMatch(Character::isISOControl)) {
                throw new IOException("Invalid Basic Auth configuration");
            }
            authorization = "Basic " + Base64.getEncoder().encodeToString(
                    (user + ":" + password).getBytes(StandardCharsets.UTF_8));
        }
        String address = env.get("LAKEWATCH_PROXY_URL");
        if (address == null || address.isBlank()) {
            proxy = null;
        } else {
            URI uri = base(address);
            if (!"http".equals(uri.getScheme()) || !"/".equals(uri.getRawPath())
                    || uri.getPort() < 1 || uri.getPort() > 65535) {
                throw new IOException("Expected an HTTP proxy URL with explicit port");
            }
            proxy = new Proxy(Proxy.Type.HTTP, InetSocketAddress.createUnresolved(uri.getHost(), uri.getPort()));
        }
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

    int post(byte[] body) throws IOException {
        var connection = open("api/v1/events");
        try {
            connection.setRequestMethod("POST");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setDoOutput(true);
            connection.setFixedLengthStreamingMode(body.length);
            try (var out = connection.getOutputStream()) { out.write(body); }
            return connection.getResponseCode();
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
