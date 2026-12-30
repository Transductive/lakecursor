package io.transductive.lakecursor;

import org.apache.iceberg.BaseCombinedScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.source.ScanContext;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;
import org.apache.iceberg.hadoop.HadoopTables;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.sun.net.httpserver.HttpServer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class IcebergPlansTest {
    @Test
    void trackingKeysMatchNativeWorkerIds(@TempDir Path dir) throws Exception {
        var fixture = new MockIcebergSource(dir);
        fixture.append();
        var serializer = fixture.source().getSplitSerializer();
        var table = new HadoopTables().load(dir.resolve("table").toUri().toString());
        try (var files = table.newScan().planFiles()) {
            var tasks = files.iterator();
            var first = tasks.next();
            var second = tasks.next();
            for (var group : List.of(new BaseCombinedScanTask(first), new BaseCombinedScanTask(first, second))) {
                var planned = IcebergSourceSplit.fromCombinedScanTask(group);
                String key = IcebergSplitIds.workerId(planned);
                var worker = serializer.deserialize(serializer.getVersion(), serializer.serialize(planned));
                assertEquals(worker.splitId(), key);
                assertEquals(key, IcebergSplitIds.workerId(worker), "returned splits retain their identity");
            }
        }
    }

    // Model only the fields read by the adapter. The MiniCluster suite exercises the real planner.
    record Planner(Table table, ScanContext scanContext) {}
    record Enumerator(Planner splitPlanner, AtomicReference<Position> enumeratorPosition) {}
    record Position(Long snapshotId) {}
    record Poll(Position fromPosition, Position toPosition, List<IcebergSourceSplit> splits) {}

    @Test void missingHeadApiDoesNotBlockConfirmedPlansOrGuessHead() throws Exception {
        var attempts = new AtomicInteger();
        Snapshot snapshot = (Snapshot) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Snapshot.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "snapshotId" -> 2L;
                    case "parentId", "timestampMillis" -> 1L;
                    case "summary" -> Map.of();
                    case "operation" -> "append";
                    default -> throw new AssertionError(method.getName());
                });
        Table table = (Table) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Table.class}, (proxy, method, args) -> {
                    if ("snapshot".equals(method.getName()) && Long.valueOf(2).equals(args[0])) return snapshot;
                    if ("currentSnapshot".equals(method.getName())) {
                        attempts.incrementAndGet();
                        throw new NoSuchMethodError();
                    }
                    throw new AssertionError(method.getName());
                });
        var from = new Position(1L);
        var to = new Position(2L);
        var pos = new AtomicReference<>(from);
        var plans = new IcebergPlans(new Enumerator(new Planner(table, ScanContext.builder().build()), pos), "main");
        var observed = new CopyOnWriteArrayList<Boolean>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                observed.add(new ObjectMapper().readTree(exchange.getRequestBody()).required("observed_head").asBoolean());
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.start();
        var processed = new ArrayList<String>();
        var tracker = new SplitTracker(p -> processed.add(p.revision()));
        var config = new LakecursorClient.Config("127.0.0.1:" + server.getAddress().getPort(), "orders", "reader", "main");
        try (var client = new LakecursorClient(config, "")) {
            plans.discovered(new Poll(from, to, List.of()), client, tracker);
            pos.set(to);
            plans.discovered(new Poll(to, to, List.of()), client, tracker);
        } finally {
            server.stop(0);
        }
        assertEquals(1, attempts.get());
        assertEquals(List.of(false), observed);
        assertEquals(List.of("2"), processed);
    }
}
