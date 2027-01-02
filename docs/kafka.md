# Kafka consumer groups

Lakecursor optionally polls Kafka-compatible brokers, including AutoMQ, using the Kafka administrative protocol. A broker bootstrap address enables collection. Source applications keep their existing consumer groups and commit behavior.

## Connect the broker

Set these variables on the server and restart it. The other reader integrations can continue sending events to the same service.

| Variable | Default | Purpose |
| --- | --- | --- |
| LAKECURSOR_KAFKA_BOOTSTRAP_SERVERS | Disabled | Comma-separated broker host:port addresses |
| LAKECURSOR_KAFKA_CLUSTER | default | Stable cluster label |
| LAKECURSOR_KAFKA_POLL_SECONDS | 30 | Delay between polls, from 5 to 3600 seconds |
| LAKECURSOR_KAFKA_TOPICS | All non-internal topics | Comma-separated topic allowlist |
| LAKECURSOR_KAFKA_GROUPS | Discover visible groups | Comma-separated consumer group allowlist |
| LAKECURSOR_KAFKA_SECURITY_PROTOCOL | PLAINTEXT | PLAINTEXT, SSL, SASL_SSL, SASL_PLAINTEXT |
| LAKECURSOR_KAFKA_SASL_MECHANISM | SCRAM-SHA-512 | PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512 |
| LAKECURSOR_KAFKA_SASL_USERNAME | | SASL username |
| LAKECURSOR_KAFKA_SASL_PASSWORD_FILE | | Mounted UTF-8 SASL password file |
| LAKECURSOR_KAFKA_SASL_PASSWORD | | SASL password supplied by the deployment |
| LAKECURSOR_KAFKA_CA_FILE | Public trust roots | Mounted PEM certificate authority for TLS |

The collector connects directly to advertised listeners. Configure a read-only Kafka principal with Describe access to monitored topics and groups (and cluster-level Describe if desired for group discovery). See the [Kafka ACL protocol documentation](https://kafka.apache.org/40/security/authorization-and-acls/). SASL_SSL protects credentials in transit. Use mounted secret and certificate files for container deployments. Ordinary Kafka monitoring uses administrative requests only. The optional Table Topic inspector additionally reads AutoMQ internal commit metadata through manual partition assignment without joining a group or committing offsets.

The standard image has Kafka support built in. Leaving the bootstrap variable unset disables all broker activity. A source build using `cargo build --no-default-features` excludes the Kafka client.

## Read the positions

Open **Datasets** and choose a topic and cluster under **Kafka topics**.
The graph opens live in **Queues**. Each vertical queue shows one partition
from its retained start to its exclusive log end. Select a group or a marker
to see its committed next offset and lag. A missing, stale or out-of-range
commit appears off scale. Drag the topic header or a group card to rearrange them.

On large topics the overview shows up to 200 partitions at a time. Each bar shows
how far the least advanced group has committed through the visible range.
A blank bar means a position is unavailable. Select a group to follow just
its commits, then choose a range to inspect up to 20 partitions in detail.
The sidebar follows the selected range. Group lag still covers the entire topic
unless you filter to a single partition. To limit repeated transfers, the browser
refreshes every five seconds when the partition count times the number of
groups plus the broker (partitions × (groups + 1)) exceeds 1,500. Filtering
to one partition restores the usual 1.5-second refresh. This setting does
not change how often Lakecursor polls the broker.

**Full range** uses the retained log start. Choose **Last 1K**, **Last 10K**
or **Last 100K** to zoom in on the tail of each partition. An upward marker
means the commit is valid but earlier than this window. Zooming leaves the
reported offset and lag unchanged. Add `&tail=10000` to a queue link to share
that scale.

**Largest lag** ranks partitions by their largest known offset lag across
groups, or just the selected group. Gold highlights mark these partitions.
Select a result to jump to that group and partition, including those outside
the visible ranges. Missing, stale and out-of-range positions are excluded.
Hover over a group or select it to trace its connections.

Choose **History** in the same menu to compare up to 500 retained polls.
Each node records the exclusive log end of each partition at one broker poll.
Live updates send new boundaries and the IDs still in the window.
Clearing history preserves the latest head and group pointers.

Select a group to follow its commits. Its marker sits on the newest sample
that every selected partition has reached. A slow partition can keep the
marker in place while the others advance. Select one partition to follow
its own position. The inspector shows the committed next offset, log end
and lag against the latest broker poll. A missing, stale or out-of-range position, or
one older than the visible samples, leaves the group in the inspector
without a marker.

Link to `/?page=datasets&dataset=kafka%3Aorders&cluster=default` for the
graph. Add `&partition=0` for a specific partition or `&view=history&limit=100`
for a 100-poll timeline. **Groups** opens the
assignments and retention gaps for that topic. The existing
`/?page=topics&cluster=default&topic=orders` link goes straight to those
details. AutoMQ Table Topics also have a materialization inspector.

In **Consumers**, select a Kafka group and topic for the same details.

- The group’s state, members, committed partition offsets, earliest retained offsets and log-end offsets.
- Total offset lag across the observed group/topic partitions. A missing commit or missing log end leaves the total unknown. A committed offset beyond the end also yields unknown.
- Offset advance per second, lag change between samples and a catch-up estimate when lag is shrinking. These estimates reset when the partition set or topic identity changes, or offsets move backwards.
- The retention gap, when a committed offset is older than the earliest retained offset. This part of the original backlog is no longer available to the reader.

Kafka offsets are partition-local. The difference is measured in offsets rather than guaranteed record counts or bytes. A commit establishes the next restart position for the consumer group. Kafka offsets and table snapshot IDs are separate position types.

In **Datasets**, choose **Partitions** on a topic row to see its partition boundaries. The dataset key is `kafka:<topic>`, with the cluster alias as its reference. Lakecursor retains these samples under the same storage cap and retention rules as table reports. The latest metadata survives a history cleanup. When a group ceases to be observable, its prior sample remains marked stale and current aggregate lag is unknown.

This integration supports classic and Kafka consumer groups with visible offsets/assignments. A scope is bounded at 4,096 partitions per topic. Larger topics are skipped. Group and topic filters can limit broker request volume. Share-group and Streams-group-specific progress are outside the current scope.

## Smoke against AutoMQ

From a source checkout:

```sh
mise run smoke:kafka
```

The smoke starts one Lakecursor service, AutoMQ and RustFS. It creates a two-partition topic, publishes 200 synthetic records, consumes them at different paces using real Kafka group consumers, compares lag against known commits, verifies an active member assignment and checks both reader and dataset views. It removes its temporary containers, networks and data volume when it finishes.

To start the disposable broker and dashboard manually, use the [Compose overlay](https://github.com/Transductive/lakecursor/blob/main/compose.kafka.yaml) from the source checkout:

```sh
docker compose -f compose.yaml -f compose.build.yaml -f compose.kafka.yaml --profile kafka up --build -d automq lakecursor
```

Open [Consumers](http://127.0.0.1:7878/?page=consumers). The broker is on the private Compose network at `automq:9092`. The automated smoke seeds the topic and readers separately. Remove a manual smoke when finished:

```sh
docker compose -f compose.yaml -f compose.build.yaml -f compose.kafka.yaml --profile kafka down --volumes
```

## Table-topic smoke

AutoMQ Table Topics materialize schema-encoded Kafka messages into an Iceberg table. This scenario runs Confluent Schema Registry and an Iceberg REST catalog with AutoMQ, RustFS and one Lakecursor server.

```sh
mise run smoke:table-topic
```

The producer registers an Avro order schema with Schema Registry, then publishes two batches of 12 orders to the table topic. AutoMQ creates the typed Iceberg table and commits both batches. Lakecursor observes five readers independently:

| Reader | Source | Measurement |
| --- | --- | --- |
| plain-audit | Regular Kafka topic | Committed partition offsets |
| table-audit | AutoMQ Table Topic | Committed partition offsets |
| table-batch-audit | AutoMQ Table Topic | Committed offsets aligned with the first snapshot |
| flink-table-orders | Iceberg table in REST catalog | Processing and checkpoint snapshot positions |
| spark-table-orders | The same Iceberg table | Processing snapshot position |

The test confirms that Kafka readers can lag while the direct Iceberg readers have caught up to the materialized table. It uses the physical Iceberg location `s3://lakecursor-table-warehouse/iceberg/smoke/table_orders` as the shared dataset alias for Flink and Spark, checks that the registry schema reached the catalog, and verifies that both consume all 24 distinct orders. The regular Kafka group remains independent.

The command prints a temporary dashboard URL and disposable credentials. The entire isolated stack is removed when the verification finishes. From a checkout of a published version containing this scenario, run `mise run smoke:table-topic:published` to pull the release images without compiling the service or reader pipelines. Override `LAKECURSOR_IMAGE_TAG` to select a published tag. Both modes run the same real smoke.

See the [AutoMQ Table Topic configuration](https://automq.mintlify.app/automq/table-topic/table-topic-configuration) and [OpenTelemetry](observability.md) for the Kafka offset metrics.

### Table Topic inspector

Opt in with `LAKECURSOR_AUTOMQ_TABLE_TOPICS`, a JSON object mapping topic names to the corresponding Iceberg REST load-table endpoints. For example:

```json
{"table_orders":"http://iceberg-rest:8181/v1/namespaces/smoke/tables/table_orders"}
```

The collector needs read access to `__automq_table_control` and `__automq_table_data`, and read access to the configured catalog endpoint. It joins a snapshot's `automq.commit.id` with the worker responses and corroborating next commit request. A missing or incomplete offset vector appears as unknown. It fetches bounded commit metadata only, and does not read business-topic records or table data files. The protocol is internal to AutoMQ and version-sensitive. The smoke uses AutoMQ 1.5.5. Keep the source topic identity and physical table mapping stable; recreate the mapping if independently recreating either resource.

Open **Table Topics** from the navigation or either dataset in the Datasets list. Each aligned batch displays partition-local exclusive next-offset positions and the matching Iceberg snapshot. Kafka groups are located at the latest retained batch their complete committed vector covers. Dashed markers show partial coverage of a batch by individual partition offsets. Table readers appear at their reported snapshot. Missing or evicted evidence leaves coverage unknown. The inspector uses the catalog's unauthenticated REST load-table endpoint in the smoke. Catalog authentication is not yet supported.

Choose **Revision graph** in the Table Topic inspector or **Graph** on the linked Kafka dataset. One Table Topic encloses two timelines. Drag ranges and snapshots independently, pick a consumer, or enable **Go live** to follow its reported position.

- **Kafka log** shows S3Stream offsets per partition. A range from 40 to 80 includes 40 and excludes 80. A group committing 80 points to the next range, or the end of the last range if caught up. Partitions can put the same group on different rows. A missing, stale or ambiguous position has no guessed marker. The log start bounds replay. It cannot establish that every record still exists in a compacted topic.
- **Iceberg** shows the snapshot chain and table readers. A bracket connects each verified range to the snapshot that first wrote it. A file rewrite adds a snapshot without reassigning offsets. A dashed historical bracket retains the original link after confirmed expiration, while Lakecursor has the evidence. The graph keeps a reader at its last reported expired snapshot and shows unknown processing lag.
- **Awaiting Iceberg** shows the difference between the last verified materialization and the Kafka log end. The footer distinguishes zero pending offsets from an unknown boundary. This says nothing about which bytes are cached or uploaded to S3.

The collector compares recently observed snapshot IDs against a newer complete [Iceberg REST inventory](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml) for the same table UUID. Use a plain load-table URL or `?snapshots=all` for automatic expiration detection. Custom query strings, a collector restart, and snapshots outside the previous 256 observations may require explicit `revision.expired` reports. Reducing the display window or evicting Lakecursor history never establishes expiration.

Optionally set `LAKECURSOR_AUTOMQ_METRICS_ENDPOINTS` to a JSON mapping of broker aliases to Prometheus scrape URLs, for example `{"broker-0":"http://automq:9090/metrics"}`. Configure AutoMQ's `s3.telemetry.metrics.exporter.uri` to expose its Prometheus metrics endpoint. Lakecursor samples WAL and block cache sizes and available cache hit/miss observations at the Kafka poll interval. Only the latest broker-wide sample is held in memory. The Table Topic smoke enables this collector. AutoMQ's `DescribeStreams` API reports internal stream offsets; the Kafka-offset S3 upload boundary and individual offsets' cache residency remain unknown.

Set `LAKECURSOR_TABLE_TOPIC_HOLD_SECONDS` for an optional inspection pause before the smoke catches up the Kafka group and removes the environment.
For iterative local runs with all three source images already built, set `LAKECURSOR_SMOKE_REUSE_LOCAL_IMAGES=true` to skip rebuilding them.
