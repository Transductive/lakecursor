package io.transductive.lakecursor

import java.nio.file.Files
import java.util.UUID

import com.fasterxml.jackson.databind.ObjectMapper
import openlakeupsert.{Config, Main}
import org.apache.spark.sql.SparkSession
import scala.jdk.CollectionConverters._

/** Exercise the real sidecar twice, including its listener shutdown and checkpoint restore. */
object UpsertSmoke {
  def main(args: Array[String]): Unit = {
    val sdk = classOf[LakecursorSpark].getProtectionDomain.getCodeSource.getLocation
    require(sdk.getPath.contains("lakecursor-spark-iceberg-4.1_2.13-"), s"Unexpected reader: $sdk")
    val endpoint = sys.env("LAKECURSOR_URL")
    val dir = Files.createTempDirectory("upsert-")
    val source = "lake.raw.customers_" + UUID.randomUUID().toString.replace("-", "")
    val sink = source + "_streaming_upsert"
    val pipeline = Files.writeString(dir.resolve("pipeline.yaml"), s"""
      |engine: spark
      |source:
      |  table: $source
      |stream:
      |  checkpoint: $dir/checkpoint
      |  trigger: availableNow
      |  maxRestarts: 0
      |merge:
      |  primaryKeys: [id]
      |  orderBy: [seq]
      |lakecursor:
      |  enabled: true
      |  endpoint: "$endpoint"
      |  reportCheckpoints: true
      |spark:
      |  spark.sql.catalog.lake: org.apache.iceberg.spark.SparkCatalog
      |  spark.sql.catalog.lake.type: hadoop
      |  spark.sql.catalog.lake.warehouse: file://$dir/warehouse
      |  spark.sql.shuffle.partitions: "2"
      |""".stripMargin)
    val config = Config.load(pipeline)
    val http = new ReportHttp(endpoint)
    val json = new ObjectMapper()

    def withSpark[A](run: SparkSession => A): A = {
      val spark = Main.session(config)
      try {
        require(spark.version.startsWith("4.1."), spark.version)
        spark.sparkContext.setLogLevel("WARN")
        run(spark)
      } finally spark.stop()
    }

    def head(spark: SparkSession, table: String): String =
      spark.sql(s"SELECT snapshot_id FROM $table.refs WHERE name = 'main'").head().getLong(0).toString

    def verify(spark: SparkSession, batch: Long, expected: Seq[(Int, Long)]): String = {
      val snapshot = head(spark, source)
      val rows = spark.sql(s"SELECT id, seq FROM $sink ORDER BY id").collect().toSeq
        .map(r => (r.getInt(0), r.getLong(1)))
      require(rows == expected, s"Unexpected sink rows: $rows")
      require(head(spark, sink) != snapshot)
      // The application drains the listener before returning from AvailableNow.
      val reader = json.readTree(http.overview()).required("consumers").elements().asScala
        .find(r => r.path("dataset").asText() == source && r.path("name").asText() == sink)
        .getOrElse(sys.error(s"Missing Lakecursor reader for $source"))
      require(reader.path("engine").asText() == "Spark" &&
        reader.path("processed").asText() == snapshot &&
        reader.path("checkpoint").asText() == snapshot &&
        reader.at("/lag/revisions").asInt(-1) == 0 &&
        reader.at("/checkpoint_lag/revisions").asInt(-1) == 0 &&
        reader.at("/spark_batch/engine_version").asText() == spark.version &&
        reader.at("/spark_batch/revision").asText() == snapshot &&
        reader.at("/spark_batch/batch_id").asLong(-1) == batch, reader.toString)
      println(s"Verified batch $batch, source snapshot $snapshot, processed and checkpoint lag 0, rows $rows")
      snapshot
    }

    withSpark { spark =>
      println(s"Spark ${spark.version} with $sdk")
      spark.sql("CREATE NAMESPACE lake.raw")
      spark.sql(s"CREATE TABLE $source (id INT, seq BIGINT) USING iceberg")
      spark.sql(s"INSERT INTO $source VALUES (1, 1), (1, 2), (2, 1)")
    }
    Main.main(Array(pipeline.toString))
    val metadata = dir.resolve("checkpoint/metadata")
    val checkpoint = Files.readString(metadata)
    val first = withSpark { spark =>
      val snapshot = verify(spark, 0, Seq(1 -> 2L, 2 -> 1L))
      spark.sql(s"INSERT INTO $source VALUES (1, 3), (3, 1)")
      snapshot
    }
    Main.main(Array(pipeline.toString))
    val second = withSpark(spark => verify(spark, 1, Seq(1 -> 3L, 2 -> 1L, 3 -> 1L)))
    require(first != second && Files.readString(metadata) == checkpoint)
  }
}
