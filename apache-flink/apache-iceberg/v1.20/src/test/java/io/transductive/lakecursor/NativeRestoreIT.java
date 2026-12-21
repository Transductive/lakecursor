package io.transductive.lakecursor;

import com.sun.net.httpserver.HttpServer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class NativeRestoreIT {
    @Test
    void limitedPlanningReportsActualHeadBeforeWorkersCatchUp(@TempDir Path dir) throws Exception {
        Files.createDirectory(dir.resolve("rows"));
        var source = new MockIcebergSource(dir);
        String first = source.append();
        String second = source.append();
        String third = source.append();
        String head = source.append();
        var limited = source.limitedSource("audit");
        source.append(); // Main advances independently. The reader follows audit.
        var json = new ObjectMapper();
        var events = new CopyOnWriteArrayList<JsonNode>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                events.add(json.readTree(exchange.getRequestBody()));
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.start();
        try {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            PlainIcebergJob.run(LakecursorIceberg.wrap(limited, endpoint, "orders"), dir, 3, 13);
            for (var event : events) {
                assertEquals("audit", event.required("reference").asText());
                assertEquals(source.dataset(), event.required("dataset").asText());
                assertEquals("orders", event.required("consumer").asText());
            }
            var heads = events.stream().filter(e -> e.path("observed_head").asBoolean())
                    .map(e -> e.required("revision").asText()).toList();
            assertEquals(java.util.List.of(head), heads);
            var completed = events.stream().filter(e -> "consumer.processed".equals(e.path("type").asText()))
                    .findFirst().orElseThrow();
            assertEquals(first, completed.required("revision").asText());
            var observed = events.subList(0, events.indexOf(completed)).stream()
                    .filter(e -> "revision.observed".equals(e.path("type").asText()))
                    .map(e -> e.required("revision").asText()).collect(Collectors.toSet());
            assertEquals(java.util.Set.of(first, second, third, head), observed);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void addAndRemoveWhileReading(@TempDir Path dir) throws Exception {
        Path rows = Files.createDirectory(dir.resolve("rows"));
        var source = new MockIcebergSource(dir);
        var requests = new CopyOnWriteArrayList<String>();
        var firstCompletion = new CompletableFuture<String>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                var body = new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
                requests.add(body);
                if (body.contains("consumer.processed")) firstCompletion.complete(body);
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.start();
        try {
            source.append();
            plain(dir, 3, 3);
            assertTrue(requests.isEmpty());
            assertPartial(rows, 12);

            String second = source.append();
            // Plan the third snapshot separately so the first fresh scan can finish
            // before the next mid-scan savepoint, regardless of file scheduling order.
            var third = firstCompletion.thenApplyAsync(body -> {
                try { return source.append(); }
                catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
            });
            var config = new LakecursorClient.Config("http://127.0.0.1:" + server.getAddress().getPort(),
                    "smoke.native", "orders", "main");
            var nativeSource = source.source();
            var wrapped = LakecursorIceberg.wrap(nativeSource, config);
            assertEquals(nativeSource.getEnumeratorCheckpointSerializer().getVersion(),
                    wrapped.getEnumeratorCheckpointSerializer().getVersion());
            PlainIcebergJob.run(wrapped, dir, 2, 27);
            assertPartial(rows, 36);
            assertTrue(firstCompletion.get(2, TimeUnit.SECONDS).contains(second));
            third.get(2, TimeUnit.SECONDS);
            int withObserver = requests.size();

            source.append();
            plain(dir, 3, 48);
            assertEquals(withObserver, requests.size(), "Callbacks continued after removal");
            for (int batch = 1; batch <= 4; batch++) {
                for (int part = 0; part < 12; part++) {
                    assertTrue(Files.exists(rows.resolve(batch + "-" + part)), "Missing row");
                }
            }
            System.out.println("Plain -> wrapped -> plain: 48 unique rows, zero callbacks after removal");
        } finally {
            server.stop(0);
        }
    }

    private static void assertPartial(Path rows, int total) throws Exception {
        try (var files = Files.list(rows)) {
            assertTrue(files.count() < total, "Expected a savepoint with unfinished splits");
        }
    }

    private static void plain(Path dir, int workers, int target) throws Exception {
        var artifact = Path.of(LakecursorIceberg.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var cp = Arrays.stream(System.getProperty("surefire.test.class.path",
                        System.getProperty("java.class.path")).split(File.pathSeparator))
                .filter(entry -> !Path.of(entry).toAbsolutePath().normalize().equals(artifact))
                .collect(Collectors.joining(File.pathSeparator));
        Path log = dir.resolve("plain-" + target + ".log");
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.util=ALL-UNNAMED", "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", cp, PlainIcebergJob.class.getName(),
                dir.toString(), Integer.toString(workers), Integer.toString(target))
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(90, TimeUnit.SECONDS), "Plain job timed out");
            assertEquals(0, process.exitValue(), () -> {
                try { return Files.readString(log); } catch (Exception e) { return e.toString(); }
            });
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }
}
