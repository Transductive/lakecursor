package io.transductive.lakecursor;

import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/** Container entry point. The shared scratch mount exists only while the jobs run. */
public final class Pipeline {
    private static final Path ROOT = Path.of("/shared");
    private static final URI S3 = URI.create("http://rustfs:9000");

    public static void main(String[] args) throws Exception {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "warn");
        if (args.length == 1 && "table-topic".equals(args[0])) {
            TableTopicReader.run();
            return;
        }
        if (args.length != 0) throw new IllegalArgumentException("Unknown smoke scenario");
        int snapshots = Integer.parseInt(System.getenv().getOrDefault("LAKECURSOR_MIXED_SNAPSHOTS", "10"));
        if (snapshots < 7 || snapshots > 40) throw new IllegalArgumentException("Expected 7 to 40 snapshots");
        String url = System.getenv().getOrDefault("LAKECURSOR_URL", "http://lakecursor:7878/");
        var http = new ReportHttp(url);
        Instant deadline = Instant.now().plus(Duration.ofSeconds(60));
        while (true) {
            try {
                http.overview();
                break;
            } catch (java.io.IOException e) {
                if (Instant.now().isAfter(deadline)) throw e;
                Thread.sleep(500);
            }
        }
        Path current = ROOT.resolve("current");
        Path dir;
        if (MixedReadersIT.ENGINE.equals("flink")) {
            dir = Files.createTempDirectory(ROOT, "mixed_");
            try (var s3 = S3Client.builder().endpointOverride(S3).forcePathStyle(true).build()) {
                s3.createBucket(b -> b.bucket(bucket(dir)));
            }
            Files.move(Files.writeString(ROOT.resolve("next"), dir.getFileName().toString()),
                    current, StandardCopyOption.ATOMIC_MOVE);
        } else {
            while (!Files.exists(current)) {
                if (Instant.now().isAfter(deadline)) throw new IllegalStateException("Flink did not create the warehouse");
                Thread.sleep(250);
            }
            dir = ROOT.resolve(Files.readString(current));
        }
        System.setProperty("lakecursor.url", url);
        System.setProperty("lakecursor.snapshots", Integer.toString(snapshots));
        System.setProperty("lakecursor.mixed", dir.toString());
        String warehouse = "s3://" + bucket(dir) + "/warehouse";
        System.out.println("Watch smoke." + dir.getFileName() + " in Lakecursor, warehouse " + warehouse);
        new MixedReadersIT().run(Map.of(
                "catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog",
                // The five concurrent readers must not block the writer's pointer commits.
                "uri", "jdbc:sqlite:" + dir.resolve("catalog.db") + "?journal_mode=WAL&busy_timeout=10000",
                "jdbc.init-catalog-tables", "false",
                "warehouse", warehouse,
                // Spark also uses the table FileIO for local streaming offset files.
                "io-impl", "org.apache.iceberg.io.ResolvingFileIO",
                "s3.endpoint", S3.toString(),
                "s3.path-style-access", "true"));
    }

    private static String bucket(Path dir) {
        return dir.getFileName().toString().replace('_', '-');
    }
}
