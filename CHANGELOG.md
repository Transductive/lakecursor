# Changelog

## 0.0.1

Lakecursor shows where Flink and Spark streaming readers are on Apache Iceberg and Apache Hudi tables. It compares each reader’s last processed position with the latest observed write. If the job checkpoints, Lakecursor also shows where it could resume.

### Try it with Docker Compose

In an empty directory, run the following commands to start five readers on one Iceberg table. Docker pulls the published images for Linux on AMD64 or ARM64.

```sh
curl -fsSLO https://raw.githubusercontent.com/Transductive/lakecursor/v0.0.1/compose.yaml
docker compose --profile smoke up
```

Open [Datasets](http://127.0.0.1:7878/?page=datasets), select the mixed table and click **Go live**. One Flink reader restores an earlier savepoint and catches up. The dashboard stays available after the jobs finish.

### What’s included

- Explore snapshot history, branches, tags and individual reader positions. Track processing lag in revisions, time, bytes, files and records when the table provides those measurements.
- Add a Java 17 reader library to a Flink or Spark job without changing its checkpoint format. Send reports over HTTP or HTTPS, or use the optional gRPC transport.
- Run in memory with Arrow and DataFusion, or store metadata in PostgreSQL or SQLite. The defaults are seven days and 50 MB. If history rolls off, Lakecursor retains the reader position and marks unavailable lag as unknown.
- Export OpenTelemetry metrics and configure Basic Auth or a proxy.

Hudi readers use completion-time boundaries and require table version 8 or newer and a V2 streaming source. Hudi byte and record lag are unavailable.

### Downloads

- `lakecursor-linux-amd64.tar.gz` contains the server image. Run `docker load -i lakecursor-linux-amd64.tar.gz`, then `docker run --rm -p 127.0.0.1:7879:7878 lakecursor:v0.0.1 --demo` to open the [simulator](http://127.0.0.1:7879/).
- `lakecursor-sdk-v1.tar.gz` contains the four reader JARs, Javadocs, optional gRPC transport, protocol schema and examples.
- `lakecursor-site.zip` contains the offline field guide and API documentation.
- `SHA256SUMS` lists the digest of each archive.

See the [field guide](https://transductive.github.io/lakecursor/) and [API Reference](https://transductive.github.io/lakecursor/docs/api/) for setup and tested connector versions.
