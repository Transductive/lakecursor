# Development

## Run the published images

With Docker Compose installed, run the following in an empty directory. The [standalone file](../../../compose.yaml) pins all three Lakecursor images to the same release. Use `docker compose --profile smoke config --images` to see the exact tags.

```sh
curl -fsSLO https://raw.githubusercontent.com/Transductive/lakecursor/main/compose.yaml
docker compose --profile smoke pull
docker compose --profile smoke up --no-build
```

| Service | Public image |
| --- | --- |
| `lakecursor` | `ghcr.io/transductive/lakecursor` |
| `flink` | `ghcr.io/transductive/lakecursor-flink-2.0.2` |
| `spark` | `ghcr.io/transductive/lakecursor-spark-3.5.7` |

Open [Datasets](http://127.0.0.1:7878/?page=datasets) and choose the `smoke.mixed_*` table. Press Ctrl+C and run `docker compose --profile smoke down` before switching to a local build.

## Build from source

From the repository root, run the five readers with Docker Compose. Source builds use Flink 2.0.2 for the mixed and Table Topic jobs. The [build override](../../../compose.build.yaml) selects the three local images tagged `:local`.

```sh
docker compose -f compose.yaml -f compose.build.yaml --profile smoke up --build
```

If you use mise, `mise run smoke:mixed` builds the same images, checks both pipeline exit codes and leaves the dashboard running. Use `mise run stop` when you finish.

## Run project tasks

Install [mise](https://mise.jdx.dev/), Docker Compose and a current stable Rust toolchain with a linker. On Windows, the default MSVC toolchain needs the Visual Studio C++ build tools and Windows SDK. Docker and CI use Temurin 17 and Maven 3.10.2.

Review `mise.toml` before trusting the checkout. Use the same commands on Windows, macOS and Linux.

```sh
mise trust
mise install
mise run check
mise run package
```

Mise calls [cargo xtask](../../../xtask/src/main.rs) for multi-step automation. The task runner has a separate manifest and lockfile so running it does not build the server. Run `mise run test:xtask` to check the runner itself. Use `mise tasks` for the full list.

## Update reader dependencies

Dependabot opens pull requests for JUnit, Maven plugins, GitHub Actions and most Rust crates. Maintainers handle the following dependencies manually, including fixes flagged by security alerts.

- **Flink, Spark, Scala, Iceberg, Hudi and Delta Lake.** Test the engine and connector together, even for a patch. When a default pipeline changes, update its image name in both Compose files and the release docs. [Hudi on Spark 4.1](../../../apache-spark/apache-hudi/v4.1.x/README.md) stays on Spark 4.1.1 until a compatible Hudi bundle passes the streaming smoke test.
- **Apache Avro for Rust.** Check the AutoMQ commit decoder and run `mise run smoke:table-topic` to verify offset ranges against Iceberg snapshots.
- **Maven and Temurin images.** Align the build and runtime JDKs with the CI setup action. Keep the same Maven image digest in both Dockerfiles and `compose.tools.yaml`. Run `mise run site:check` to rebuild the reader JARs and Javadocs.

## Check the service

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

Run `mise run test:postgres` to create disposable databases automatically. For a manual run, set `LAKECURSOR_TEST_POSTGRES`, `LAKECURSOR_TEST_CAP_POSTGRES`, `LAKECURSOR_TEST_UI_POSTGRES` and `LAKECURSOR_TEST_ATOMIC_POSTGRES` to four separate empty, disposable databases. Then run `cargo test --locked -- --include-ignored` to exercise storage limits, selective deletion, atomic writes and restart recovery.

## Check the clients

```sh
mise run up
mise run smoke:flink
mise run smoke:flink-2.1
mise run smoke:flink-2.2
mise run smoke:flink-2.3
mise run smoke:spark
mise run smoke:spark-4.1
mise run smoke:delta-spark-4.1
mise run smoke:mixed
mise run smoke:hudi-spark
mise run smoke:hudi-spark-4.1
mise run smoke:hudi-flink
mise run smoke:hudi-flink-2.1
```

The [integration guide](@/docs/testing.md) describes the expected positions and output checks. Run `mvn package` inside the version directory of a reader to build its runtime and Javadoc JARs. For example, from the repository root run

```sh
mvn -f apache-flink/apache-iceberg/v2.0.x/pom.xml package
mise run sdk
```

## Reader compatibility

Flink and Spark readers live under `apache-<engine>/<format>/v<major>.<minor>.x/`. The format directories are `apache-iceberg`, `apache-hudi` and `delta-lake`. The `x` means the patches share an implementation. The POM pins the exact engine and connector versions used in tests. The table lists the combinations we verify.

Flink builds follow the [Apache Iceberg support matrix](https://iceberg.apache.org/multi-engine-support/#apache-flink). Use Iceberg 1.11.0 with Flink 2.0 and 2.1, and Iceberg 1.12.0 with Flink 2.2 and 2.3.

The Spark 4.1 readers share the `v4.1.x` convention. We test Iceberg and Delta Lake on Spark 4.1.4. Hudi 1.2.1 needs the Jackson version shipped with Spark 4.1.1. Keep dependency constraints in the POM and document them in the reader guide. Only create an exact patch directory when that patch needs different Lakecursor code.

| Source project | Tested dependencies | Artifact ID |
| --- | --- | --- |
| [Iceberg on Flink 2.0](../../../apache-flink/apache-iceberg/v2.0.x/README.md) | Flink 2.0.2, Iceberg 1.11.0 | `lakecursor-flink-iceberg-2.0` |
| [Iceberg on Flink 2.1](../../../apache-flink/apache-iceberg/v2.1.x/README.md) | Flink 2.1.3, Iceberg 1.11.0 | `lakecursor-flink-iceberg-2.1` |
| [Iceberg on Flink 2.2](../../../apache-flink/apache-iceberg/v2.2.x/README.md) | Flink 2.2.2, Iceberg 1.12.0 | `lakecursor-flink-iceberg-2.2` |
| [Iceberg on Flink 2.3](../../../apache-flink/apache-iceberg/v2.3.x/README.md) | Flink 2.3.1, Iceberg 1.12.0 | `lakecursor-flink-iceberg-2.3` |
| [Hudi on Flink 2.0](../../../apache-flink/apache-hudi/v2.0.x/README.md) | Flink 2.0.2, Hudi 1.2.1 | `lakecursor-flink-hudi-2.0` |
| [Hudi on Flink 2.1](../../../apache-flink/apache-hudi/v2.1.x/README.md) | Flink 2.1.3, Hudi 1.2.1 | `lakecursor-flink-hudi-2.1` |
| [Iceberg on Spark 3.5](../../../apache-spark/apache-iceberg/v3.5.x/README.md) | Spark 3.5.7, Scala 2.12, Iceberg 1.10.2 | `lakecursor-spark-iceberg-3.5_2.12` |
| [Hudi on Spark 3.5](../../../apache-spark/apache-hudi/v3.5.x/README.md) | Spark 3.5.7, Scala 2.12, Hudi 1.2.1 | `lakecursor-spark-hudi-3.5_2.12` |
| [Iceberg on Spark 4.1](../../../apache-spark/apache-iceberg/v4.1.x/README.md) | Spark 4.1.4, Scala 2.13, Iceberg 1.12.0 | `lakecursor-spark-iceberg-4.1_2.13` |
| [Delta Lake on Spark 4.1](../../../apache-spark/delta-lake/v4.1.x/README.md) | Spark 4.1.4, Scala 2.13.17, Delta Lake 4.5.0 | `lakecursor-spark-delta-4.1_2.13` |
| [Hudi on Spark 4.1](../../../apache-spark/apache-hudi/v4.1.x/README.md) | Spark 4.1.1, Scala 2.13, Hudi 1.2.1 | `lakecursor-spark-hudi-4.1_2.13` |

- `java/core` supplies transport and identity. `java/hudi` reads completion timelines for both engines. `java/grpc` builds the optional transport plugin.
- `apache-flink/common` observes native assignments, worker acknowledgements and checkpoint barriers. Iceberg shares its adapter and tests across Flink 2.0 through 2.3. Hudi covers Flink 2.0 and 2.1. Iceberg matches worker acknowledgements by ordered file ranges because task class names can change during serialization. Hudi uses its native split IDs. An unsupported plan stops observation for that execution. Missing optional detail does not invalidate confirmed processing.
- `apache-spark/common` filters query runs and queues advancing batches on the driver. The shared format adapter recognizes the connector source and interprets its offsets. A new execution gets a new adapter.
- Each format's `common` directory holds reporting code shared by that format's engine versions. Maven compiles these sources directly into each reader.

Keep version-specific field access and offset handling in the version directory. Register a new module in `xtask/src/java.rs` to include it in the CI matrix and SDK. Add its Compose mounts and guide, then run the shared contract tests and the connector's native restore tests. Shared artifact IDs use the major and minor numbers. A patch-specific implementation includes all three numbers in its artifact ID. `mise run release:check` verifies these names against the directory and POM.

## Publish containers

Maintainers can run [Publish container images](https://github.com/Transductive/lakecursor/actions/workflows/images.yml) on `main`. The workflow runs the mixed Iceberg smoke on native Linux AMD64 and ARM64 runners. Once both pass, it publishes each image to GHCR under `sha-<full commit SHA>`.

Prepare the release in one pull request. Update the changelog, Cargo version and lockfile, Maven modules, all three tags in [compose.yaml](../../../compose.yaml) and the simulator commands in the README and getting-started guide. Match the pipeline image names to the default reader POMs.

After merging, wait for the server and SDK workflows on `main` to pass, then push the matching `v<version>` tag at that commit. The release reuses those checks and the SDK and guide archives for the exact commit. It runs any missing checks and rebuilds expired archives. The release workflow verifies the candidate images with Compose and AutoMQ Table Topics before promoting the version and `latest` tags. Test that file in an empty directory with `docker compose --profile smoke pull` and `docker compose --profile smoke up --no-build`. When a new engine version creates a new package, check that it allows anonymous pulls before merging.

## Check the website

```sh
mise run site:check
mise run site:serve
```

The build reads the repository guides, builds the Javadocs, renders the site with Zola and checks internal links. The local preview listens on port 8788. After publication, GitHub Actions deploys the verified site archive from the release to [GitHub Pages](https://transductive.github.io/lakecursor/).
