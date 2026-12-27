package io.transductive.lakecursor;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Type;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

final class TableTopicScenario {
    static final Path ROOT = Path.of("/shared");
    static final String TABLE = "topic_catalog.smoke.table_orders";
    static final TableIdentifier IDENTIFIER = TableIdentifier.of("smoke", "table_orders");
    static final int EXPECTED_RECORDS = 24;
    static final Path COMPLETE = ROOT.resolve("table-topic-complete");
    static final String ENDPOINT = System.getenv().getOrDefault("LAKECURSOR_REPORT_ENDPOINT",
            System.getenv().getOrDefault("LAKECURSOR_URL", "http://lakecursor:7878/"));
    static final Map<String, String> CATALOG = Map.of(
            "uri", "http://iceberg-rest:8181",
            "warehouse", "s3://lakecursor-table-warehouse/iceberg",
            "io-impl", "org.apache.iceberg.io.ResolvingFileIO",
            "s3.endpoint", "http://rustfs:9000", "s3.path-style-access", "true");

    private TableTopicScenario() {}

    static RESTCatalog catalog() {
        var catalog = new RESTCatalog();
        catalog.initialize("topic_catalog", CATALOG);
        return catalog;
    }

    static Table table(RESTCatalog catalog) {
        Table table = catalog.loadTable(IDENTIFIER);
        require(table.currentSnapshot() != null, "Table Topic has no committed snapshot");
        require(table.schema().findField("order_id").type().typeId() == Type.TypeID.LONG
                && table.schema().findField("amount").type().typeId() == Type.TypeID.INTEGER,
                "Registry schema did not reach Iceberg");
        return table;
    }

    static Instant deadline() {
        return Instant.now().plus(Duration.ofMinutes(5));
    }

    static void checkDeadline(Instant deadline) {
        require(Instant.now().isBefore(deadline), "Table-topic smoke timed out");
    }

    static boolean complete() {
        return Files.exists(COMPLETE);
    }

    static void require(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }

    static void verifyOrder(long id, int amount) {
        require(id > 0 && id <= EXPECTED_RECORDS && amount == id * 10,
                "Unexpected Iceberg order: " + id + " / " + amount);
    }
}
