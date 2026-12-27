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

The collector connects directly to advertised listeners. Configure a read-only Kafka principal with Describe access to monitored topics and groups (and cluster-level Describe if desired for group discovery). See the [Kafka ACL protocol documentation](https://kafka.apache.org/40/security/authorization-and-acls/). SASL_SSL protects credentials in transit. Use mounted secret and certificate files for container deployments. The observer never subscribes to a topic, joins a consumer group, reads record contents, produces or commits offsets.

The standard image has Kafka support built in. Leaving the bootstrap variable unset disables all broker activity. A source build using `cargo build --no-default-features` excludes the Kafka client.

## Read the positions

In **Consumers**, select a Kafka group and topic to see:

- The group’s state, members, committed partition offsets, earliest retained offsets and log-end offsets.
- Total offset lag across the observed group/topic partitions. A missing commit or missing log end leaves the total unknown. A committed offset beyond the end also yields unknown.
- Offset advance per second, lag change between samples and a catch-up estimate when lag is shrinking. These estimates reset when the partition set or topic identity changes, or offsets move backwards.
- The retention gap, when a committed offset is older than the earliest retained offset. This part of the original backlog is no longer available to the reader.

Kafka offsets are partition-local. The difference is measured in offsets rather than guaranteed record counts or bytes. A commit establishes the next restart position for the consumer group. Kafka offsets and table snapshot IDs are separate position types.

In **Datasets**, expand a Kafka topic to see its partition boundaries. The dataset key is `kafka:<topic>`, with the cluster alias as its reference. Lakecursor retains these samples under the same storage cap and retention rules as table reports. The latest metadata survives a history cleanup. When a group ceases to be observable, its prior sample remains marked stale and current aggregate lag is unknown.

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

The producer registers an Avro order schema with Schema Registry, then publishes two batches of 12 orders to the table topic. AutoMQ creates the typed Iceberg table and commits both batches. Lakecursor observes four readers independently:

| Reader | Source | Measurement |
| --- | --- | --- |
| plain-audit | Regular Kafka topic | Committed partition offsets |
| table-audit | AutoMQ Table Topic | Committed partition offsets |
| flink-table-orders | Iceberg table in REST catalog | Processing and checkpoint snapshot positions |
| spark-table-orders | The same Iceberg table | Processing snapshot position |

The test confirms that Kafka readers can lag while the direct Iceberg readers have caught up to the materialized table. It uses the physical Iceberg location `s3://lakecursor-table-warehouse/iceberg/smoke/table_orders` as the shared dataset alias for Flink and Spark, checks that the registry schema reached the catalog, and verifies that both consume all 24 distinct orders. The regular Kafka group remains independent.

The command prints a temporary dashboard URL and disposable credentials. The entire isolated stack is removed when the verification finishes. From a checkout of a published version containing this scenario, run `mise run smoke:table-topic:published` to pull the release images without compiling the service or reader pipelines. Override `LAKECURSOR_IMAGE_TAG` to select a published tag. Both modes run the same real smoke.

See the [AutoMQ Table Topic configuration](https://automq.mintlify.app/automq/table-topic/table-topic-configuration) and [OpenTelemetry](observability.md) for the Kafka offset metrics.
