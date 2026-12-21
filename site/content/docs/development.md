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

The PostgreSQL tests use three separate empty disposable databases. Set `LAKEWATCH_TEST_POSTGRES`, `LAKEWATCH_TEST_CAP_POSTGRES` and `LAKEWATCH_TEST_UI_POSTGRES` to those URLs, then run `cargo test --locked -- --include-ignored`. The tests exercise migrations and deletion. Use only temporary databases.

## Check the clients

```sh
mise run up
mise run smoke:flink
mise run smoke:spark
mise run smoke:mixed
mise run smoke:hudi-spark
mise run smoke:hudi-flink
```

The [integration guide](@/docs/testing.md) describes the expected positions and output checks. Run `mvn package` inside `flink`, `spark`, `hudi-flink` or `hudi-spark` for unit tests and the corresponding Javadoc JAR.

## Publish containers

Maintainers can run [Publish container images](https://github.com/Transductive/lakewatch/actions/workflows/images.yml) on `main`. The workflow runs the mixed Iceberg smoke on native Linux AMD64 and ARM64 runners. Once both pass, it publishes `latest` and `sha-<full commit SHA>` for each image on GHCR.

Update the three commit tags in [compose.yaml](../../../compose.yaml) together in a follow-up pull request. Test that file in an empty directory with `docker compose --profile smoke pull` and `docker compose --profile smoke up --no-build`. When a new engine version creates a new package, check that it allows anonymous pulls before merging.

## Check the website

```sh
mise run site:check
mise run site:serve
```

The build reads the repository guides, builds the Javadocs, renders the site with Zola and checks internal links. The local preview listens on port 8788. GitHub Actions deploys the verified site from the public main branch to [GitHub Pages](https://transductive.github.io/lakewatch/).
