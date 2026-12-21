package io.transductive.lakecursor;

import com.sun.net.httpserver.HttpServer;
import io.transductive.lakecursor.spi.ReportPlugin;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.CopyOnWriteArrayList;

/** Exercises the shipped JARs without Spark, Flink or Maven's test classpath. */
public final class TransportCheck {
    private static final String JSON = "application/json";
    private static final String PROTO = "application/protobuf";

    public static void main(String[] args) throws Exception {
        boolean binary = Boolean.parseBoolean(args[0]);
        var plugin = ServiceLoader.load(ReportPlugin.class).findFirst();
        if (plugin.isPresent() != binary) throw new AssertionError("Unexpected provider");
        var types = new CopyOnWriteArrayList<String>();
        var bodies = new CopyOnWriteArrayList<byte[]>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/lakecursor/api/v1/events", exchange -> {
            try (exchange) {
                types.add(exchange.getRequestHeaders().getFirst("Content-Type"));
                bodies.add(exchange.getRequestBody().readAllBytes());
                exchange.getResponseHeaders().set("Accept-Post", JSON + ", " + PROTO);
                exchange.sendResponseHeaders(binary && types.size() == 3 ? 415 : 200, -1);
            }
        });
        server.start();
        String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/lakecursor/";
        ReportTransport.JsonEncoder json = value -> ("{\"event_id\":\"" + ((Map<?, ?>) value).get("event_id")
                + "\"}").getBytes(StandardCharsets.UTF_8);
        try (var transport = new ReportTransport(url, json)) {
            for (String id : List.of("a", "b", "c", "d")) transport.send(Map.of("event_id", id));
            var expected = binary ? List.of(JSON, PROTO, PROTO, JSON, JSON) : List.of(JSON, JSON, JSON, JSON);
            if (!types.equals(expected)) throw new AssertionError(types);
            if (binary && (!Arrays.equals(bodies.get(1), plugin.orElseThrow().encode(Map.of("event_id", "b")))
                    || !Arrays.equals(bodies.get(3), json.encode(Map.of("event_id", "c"))))) {
                throw new AssertionError("Encoding or retry ID changed");
            }
        } finally {
            server.stop(0);
        }
    }
}
