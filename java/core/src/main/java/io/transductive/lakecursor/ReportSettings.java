package io.transductive.lakecursor;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Map;

/** Read credentials only on the driver or coordinator. */
record ReportSettings(String authorization, InetSocketAddress proxy, long maxReportBytes) {
    @Override public String toString() { return "ReportSettings[redacted]"; }

    // A job may upgrade its JAR before its driver environment changes.
    private static String setting(Map<String, String> env, String name) {
        return env.getOrDefault("LAKECURSOR_" + name, env.get("LAKEWATCH_" + name));
    }

    static ReportSettings read(Map<String, String> env) throws IOException {
        String authorization;
        InetSocketAddress proxy;
        String user = setting(env, "BASIC_USER");
        String password = setting(env, "BASIC_PASSWORD");
        String file = setting(env, "BASIC_PASSWORD_FILE");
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
        String address = setting(env, "PROXY_URL");
        if (address == null || address.isBlank()) {
            proxy = null;
        } else {
            URI uri = ReportHttp.base(address);
            if (!"http".equals(uri.getScheme()) || !"/".equals(uri.getRawPath())
                    || uri.getPort() < 1 || uri.getPort() > 65535) {
                throw new IOException("Expected an HTTP proxy URL with explicit port");
            }
            proxy = InetSocketAddress.createUnresolved(uri.getHost(), uri.getPort());
        }
        // If the deployment supplies the server's limit here too, avoid a rejected upload.
        long limit;
        try {
            String configured = setting(env, "MAX_REPORT_BYTES");
            limit = configured == null ? 0xffff_ffffL : Long.parseLong(configured);
        } catch (NumberFormatException invalid) {
            throw new IOException("Invalid LAKECURSOR_MAX_REPORT_BYTES");
        }
        if (limit <= 0 || limit > 0xffff_ffffL) throw new IOException("Invalid LAKECURSOR_MAX_REPORT_BYTES");
        return new ReportSettings(authorization, proxy, limit);
    }
}
