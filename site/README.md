# Lakecursor field guide

The site uses Zola 0.23.6, the Rust static site generator. The blue and gray palette and the three-layer icon come from the Lakecursor dashboard. The homepage example runs entirely in the browser and uses four illustrative snapshot labels. It never contacts a Lakecursor instance.

## Preview locally

Install [mise](https://mise.jdx.dev/), a Rust toolchain with a linker and Docker with Compose. From the repository root, review `mise.toml` and run

```sh
mise trust
mise install
mise run site:serve
```

Open [localhost:8788](http://127.0.0.1:8788/). Stop with Ctrl+C. To build without serving, run `mise run site:check`.

The build runs the SDK unit tests and Java 17 Javadoc with warnings treated as errors, builds the static site and checks internal HTML links, assets and fragments. To iterate on prose with an existing matching SDK, run `mise run site:render`.

## Edit a guide

The [Rust task](../xtask/src/site.rs) reads the integration READMEs, [usage guides](../docs), [deployment guide](../deploy/README.md) and [SDK contract](../proto/SDK-v1.md). Edit those Markdown files directly. Titles, summaries and navigation order live in the GUIDES list. The build assembles a temporary Zola content tree. The [API index](content/docs/api.md) and [development guide](content/docs/development.md) live here. The generated Javadoc lives under `api/flink/`, `api/spark/`, `api/hudi-flink/` and `api/hudi-spark/` in the output.

## Publishing

The [documentation workflow](../.github/workflows/docs.yml) uploads `dist/lakecursor-site.zip` and `dist/lakecursor-sdk-v1.tar.gz` to GitHub Actions for 14 days. Extract the site ZIP and serve the directory with a static HTTP server. Relative links support a project prefix such as `/lakecursor/`. The archive includes `.nojekyll`. On the public main branch, a successful build deploys the same site to [GitHub Pages](https://transductive.github.io/lakecursor/). Pull requests only build and verify the site.

Run `mise run package` to build the SDK, site and Linux amd64 image locally. The task probes a temporary container on an ephemeral loopback port and writes `dist/SHA256SUMS`. Nothing is published.

The [release workflow](../.github/workflows/release.yml) runs on version tags such as `v0.0.1` whose commit is on main. It reruns the server, streaming and documentation checks, builds the Linux amd64 Docker image, checks its health endpoint and attaches the three archives and SHA256SUMS to a public GitHub Release. The release check requires a matching tag, Rust package, lockfile and Maven versions. The release uses the matching entry in [CHANGELOG.md](../CHANGELOG.md).
