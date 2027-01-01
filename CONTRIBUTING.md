# Contributing to Lakecursor

Bug reports, documentation fixes and connector tests are welcome.
For security issues, follow [SECURITY.md](SECURITY.md).

## Reproduce a Problem

Include your Lakecursor version, engine and table format versions, whether
checkpointing was enabled, and the positions you expected to see. Use
synthetic data and redact credentials and private table names.

## Local Setup

To reproduce a report with published images, follow [Your First Reader](docs/getting-started.md).
To test changes in your checkout, use the [source build](site/content/docs/development.md#build-from-source).
Run the commands below from the repository root.

## Build and Test

Install mise, stable Rust with a linker, and Docker Compose. Review
`mise.toml` and the Rust tasks in `xtask/` before trusting the checkout.

```sh
mise trust
mise install
mise run check
```

Run `mise run up` to start the service and `mise run demo` for an isolated
simulator. Open the [service](http://127.0.0.1:7878/) or the
[simulator](http://127.0.0.1:7879/). Use `mise run stop` to stop both and
keep their volumes. See the [field guide build](site/README.md) for site changes.

Use `mise tasks` to list commands. The [testing guide](docs/testing.md)
covers real streaming jobs and disposable storage. Smoke tests write reader
reports, so use an isolated Lakecursor instance.

## Debugging in RustRover

Inspect processing lag before and after a checkpoint. This test builds a reader history in memory and needs no running Compose stack.

1. Open the repository root in RustRover. Select the Rust toolchain pinned in [rust-toolchain.toml](rust-toolchain.toml) and let Cargo load the project.
2. In [the telemetry test](src/telemetry.rs), set a breakpoint on `model.apply(event(CHECKPOINT, "base"), 700);`.
3. Open **Run → Edit Configurations**, add a [Cargo configuration](https://www.jetbrains.com/help/rust/performing-tests.html) and set the working directory to the repository root. Paste the following line into **Command**. RustRover supplies the `cargo` executable.

```text
test --locked --lib --config profile.test.package.lakecursor.debug=2 processing_lag_and_optional_durable_lag_are_independent
```

Choose **Debug** on that configuration. The reader has processed the head, but it has no checkpoint yet. Step over the checkpoint and the next call to `gauges`. The processing lag stays at zero while the checkpoint lag becomes 1,200 bytes.

The development profile disables debug information. This [Cargo override](https://doc.rust-lang.org/cargo/reference/profiles.html#overrides) restores symbols for the lakecursor package for this test build only. Keep it in the IDE configuration so the shared build stays unchanged.

## Send a Change

All changes to `main` go through pull requests, including maintainer changes.
Open a focused PR against `main`. Describe what changed, which
tests you ran and any compatibility implications. Keep reader integrations
removable without changing native checkpoint formats. Preserve the distinction
between unknown lag and a measured zero.

Resolve review threads and keep the branch current with `main`. Squash merging
requires passing CI and approval from [@MarquisC](https://github.com/MarquisC),
the code owner. Changes to the diff dismiss previous approvals. Only @MarquisC
can override review or CI requirements on a PR. Direct pushes, force-pushes and
deletion of `main` are blocked for everyone.

Keep two GitHub Actions checks required on `main`. [`Server checks`](.github/workflows/server.yml)
requires Rust and every reader selected by `cargo xtask ci:matrix` for code
changes. The [change classifier](.github/ci-scope.sh) skips streaming tests
for unrelated readers and static assets. AutoMQ table-topic changes, including
its Spark and Flink Iceberg readers, run the table-topic test. Kafka, shared
server code, build tooling and unknown paths run both streaming tests.
Manual runs always run both. Releases reuse a successful main run only when
both streaming tests passed for the tagged commit.

[`package`](.github/workflows/docs.yml) covers the SDK, field guide and workflow checks.
Changes confined to [the Zola project](site/README.md), documentation, CODEOWNERS
or Dependabot configuration run `mise -C site run preview` without compiling the server
or SDK. A change confined to server code in `src/`, `static/` or `templates/`
keeps the server tests and lint checks and skips the guide and SDK build.
Mixed site and server changes and protocol sources in `proto/` run full validation.
Releases without matching full validation run
the missing checks on the tag. When adding a reader, register it in
[`READERS`](xtask/src/java.rs) so the matrix and merge check cover it automatically.

Update the connector README and Javadocs alongside API changes. Run
`mise run site:check` to verify the published examples and links.
Lakecursor contributions are distributed under the [MIT license](LICENSE).
