# Development

Install [mise](https://mise.jdx.dev/), Docker Compose and a current stable Rust toolchain with a linker. On Windows, the default MSVC toolchain needs the Visual Studio C++ build tools and Windows SDK. The Docker builds provide Java 17 and Maven 3.9.

## Run project tasks

Review `mise.toml` before trusting the checkout. Use the same commands on Windows, macOS and Linux.

```sh
mise trust
mise install
mise run check
mise run package
```

Mise calls [cargo xtask](../../../xtask/src/main.rs) for multi-step automation. The task runner has a separate manifest and lockfile so running it does not build the server. Run `mise run test:xtask` to check the runner itself. Use `mise tasks` for the full list.

## Check the service

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

The PostgreSQL tests use three separate empty disposable databases. Set `LAKECURSOR_TEST_POSTGRES`, `LAKECURSOR_TEST_CAP_POSTGRES` and `LAKECURSOR_TEST_UI_POSTGRES` to those URLs, then run `cargo test --locked -- --include-ignored`. The tests exercise migrations and deletion. Use only temporary databases.

## Check the clients

```sh
mise run up
mise run smoke:flink
mise run smoke:spark
mise run smoke:mixed
mise run smoke:hudi-spark
mise run smoke:hudi-flink
```

The [integration guide](@/docs/testing.md) describes the expected positions and output checks. Run `mvn package` inside the version directory of a reader to build its runtime and Javadoc JARs. For example, from the repository root run

```sh
mvn -f apache-flink/apache-iceberg/v1.20/pom.xml package
mise run sdk
```

## Reader compatibility

Maven selects one adapter when building the JAR. The directory names follow the engine major and minor version. The POM pins the engine patch and connector release. The support table lists the combinations we test.

| Source project | Tested dependencies | Artifact ID |
| --- | --- | --- |
| [Iceberg on Flink](../../../apache-flink/apache-iceberg/v1.20/README.md) | Flink 1.20.6, Iceberg 1.10.2 | `lakecursor-flink-iceberg-1.20` |
| [Hudi on Flink](../../../apache-flink/apache-hudi/v1.20/README.md) | Flink 1.20.6, Hudi 1.2.1 | `lakecursor-flink-hudi-1.20` |
| [Iceberg on Spark](../../../apache-spark/apache-iceberg/v3.5/README.md) | Spark 3.5.7, Scala 2.12, Iceberg 1.10.2 | `lakecursor-spark-iceberg-3.5_2.12` |
| [Hudi on Spark](../../../apache-spark/apache-hudi/v3.5/README.md) | Spark 3.5.7, Scala 2.12, Hudi 1.2.1 | `lakecursor-spark-hudi-3.5_2.12` |

- `java/core` supplies transport and identity. `java/hudi` reads completion timelines for both engines. `java/grpc` builds the optional transport plugin.
- `apache-flink/common` observes native assignments, worker acknowledgements and checkpoint barriers. Each versioned adapter interprets connector plans, split requests and pending work on restore. An unsupported plan stops observation for that execution. Missing optional detail does not invalidate confirmed processing.
- `apache-spark/common` filters query runs and queues advancing batches on the driver. The versioned adapter recognizes the connector source and interprets its offsets. A new execution gets a new adapter.
- Each format's `common` directory holds reporting code shared by that format's engine versions. Maven compiles these sources directly into each reader.

When adding a new line, keep private field access and offset assumptions in the version directory. Register the module in `xtask/src/java.rs`, add its Compose mounts, guide and CI matrix entry, and run the common contract tests with the connector's native restore tests. Add a new adapter only when compatibility requires different code or a different binary dependency.

## Publish containers

Maintainers can run [Publish container images](https://github.com/Transductive/lakecursor/actions/workflows/images.yml) on `main`. The workflow runs the mixed Iceberg smoke on native Linux AMD64 and ARM64 runners. Once both pass, it publishes `latest` and `sha-<full commit SHA>` for each image on GHCR.

For the first Lakecursor publication, switch the service name, environment variables and volume configuration to match the source build, then remove the legacy image name mapping in `xtask/src/release.rs`. Update all three package names and commit tags in [compose.yaml](../../../compose.yaml) together in a follow-up pull request. Test that file in an empty directory with `docker compose --profile smoke pull` and `docker compose --profile smoke up --no-build`. When a new engine version creates a new package, check that it allows anonymous pulls before merging.

## Check the website

```sh
mise run site:check
mise run site:serve
```

The build reads the repository guides, builds the Javadocs, renders the site with Zola and checks internal links. The local preview listens on port 8788. GitHub Actions deploys the verified site from the public main branch to [GitHub Pages](https://transductive.github.io/lakecursor/).
