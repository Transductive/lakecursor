package io.transductive.lakecursor;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class ReportHttpTest {
    @Test void sendsPrefixedRequestsThroughExplicitProxyWithoutFollowingRedirects(@TempDir Path dir)
            throws Exception {
        var requests = new CopyOnWriteArrayList<String>();
        var proxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        proxy.createContext("/", exchange -> {
            try (exchange) {
                requests.add(exchange.getRequestURI() + " " + exchange.getRequestHeaders().getFirst("Authorization"));
                exchange.getResponseHeaders().add("Location", "http://other.invalid/");
                exchange.sendResponseHeaders(307, -1);
            }
        });
        proxy.start();
        try {
            Path secret = Files.writeString(dir.resolve("password"), "p:ass\r\n");
            var env = Map.of("LAKECURSOR_PROXY_URL", "http://127.0.0.1:" + proxy.getAddress().getPort(),
                    "LAKECURSOR_BASIC_USER", "user", "LAKECURSOR_BASIC_PASSWORD_FILE", secret.toString());
            for (String suffix : new String[]{"", "/"}) {
                var http = new ReportHttp("http://backend.invalid/apps/watch" + suffix, env);
                assertEquals(307, http.post(new byte[]{1}));
            }
            assertEquals(2, requests.size());
            for (var request : requests) assertEquals(
                    "http://backend.invalid/apps/watch/api/v1/events Basic dXNlcjpwOmFzcw==", request);
        } finally {
            proxy.stop(0);
        }
    }

    @Test void rejectsIncompleteOrEmbeddedSecrets() {
        assertThrows(IOException.class, () -> new ReportHttp("https://example.org", Map.of("LAKECURSOR_BASIC_USER", "abc")));
        assertThrows(IllegalArgumentException.class, () -> ReportHttp.base("https://user:pw@example.org"));
        assertThrows(IllegalArgumentException.class, () -> ReportHttp.base("https://example.org/path?token=abc"));
    }
}
