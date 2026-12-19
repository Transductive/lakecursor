# Development

From a checkout, use Docker Compose to build the service, package the clients and run the integration tests. For native development use a current Rust stable toolchain, a C linker, Java 17 and Maven 3.9.

## Check the service

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

The PostgreSQL tests use three separate empty disposable databases. Set `LAKEWATCH_TEST_POSTGRES`, `LAKEWATCH_TEST_CAP_POSTGRES` and `LAKEWATCH_TEST_UI_POSTGRES` to those URLs, then run `cargo test --locked -- --include-ignored`. The tests exercise migrations and deletion. Use only temporary databases.

## Check the clients

```sh
docker compose up -d --build lakewatch
docker compose run --rm flink-smoke
docker compose run --rm spark-smoke
docker compose run --rm mixed-smoke
docker compose run --rm hudi-spark-smoke
docker compose run --rm hudi-flink-smoke
```

The [integration guide](@/docs/testing.md) describes the expected positions and output checks. Run `mvn package` inside `flink`, `spark`, `hudi-flink` or `hudi-spark` for unit tests and the corresponding Javadoc JAR.

## Check the website

Install [mise](https://mise.jdx.dev/), Python 3.12 or newer, and Docker Compose. Review the repository’s mise.toml before trusting it.

```sh
mise trust
mise install
mise run site:check
mise run site:serve
```

The build reads the repository guides, builds the Javadocs, renders the site with Zola and checks internal links. The local preview listens on port 8788. The resulting static files stay private until you choose to host them.
