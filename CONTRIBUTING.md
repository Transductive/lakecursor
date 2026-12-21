# Contributing to Lakewatch

Bug reports, documentation fixes and connector tests are welcome.
For security issues, follow [SECURITY.md](SECURITY.md).

## Reproduce a problem

Include your Lakewatch version, engine and table format versions, whether
checkpointing was enabled, and the positions you expected to see. Use
synthetic data and redact credentials and private table names.

## Build and test

Install mise, stable Rust with a linker, and Docker Compose. Review
`mise.toml` and the Rust tasks in `xtask/` before trusting the checkout.

```sh
mise trust
mise install
mise run check
```

Use `mise tasks` to list commands. The [testing guide](docs/testing.md)
covers real streaming jobs and disposable storage. Smoke tests write reader
reports, so use an isolated Lakewatch instance.

## Send a change

Open a focused pull request against `main`. Describe what changed, which
tests you ran and any compatibility implications. Keep reader integrations
removable without changing native checkpoint formats. Preserve the distinction
between unknown lag and a measured zero.

Update the connector README and Javadocs alongside API changes. Run
`mise run site:check` to verify the published examples and links.
Lakewatch contributions are distributed under the [MIT license](LICENSE).
