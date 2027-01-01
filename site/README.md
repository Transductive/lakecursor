# Lakecursor field guide

The site uses Zola 0.23.6 and follows [Basis](https://transductive.github.io/basis/) for typography, spacing and navigation. Lakecursor uses blue for reader positions and links. The homepage example and guide search run entirely in the browser. Search matches guide titles, descriptions and section headings. Press Ctrl+K or ⌘K to open it.

DM Sans and IBM Plex Mono are served locally. Their SIL Open Font Licenses are included in [static/fonts](static/fonts). Keep the four snapshot labels, operations and lag values in sync with the [graph guide](../docs/readers.md).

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

The [Rust task](../xtask/src/site.rs) reads the integration READMEs, [usage guides](../docs), [deployment guide](../deploy/README.md) and [SDK contract](../proto/SDK-v1.md). Edit those Markdown files directly. Titles, summaries and navigation order live in the GUIDES list. The build assembles a temporary Zola content tree. The [API index](content/docs/api.md) and [development guide](content/docs/development.md) live here. The build generates `api/<reader>/` for each SDK module. The API index links to each version, including `api/delta-spark-4.1/`.

## Publishing

The [documentation workflow](../.github/workflows/docs.yml) uploads `dist/lakecursor-site.zip` and `dist/lakecursor-sdk-v1.tar.gz` to GitHub Actions for 14 days. Extract the site ZIP and serve the directory with a static HTTP server. Relative links support a project prefix such as `/lakecursor/`. The archive includes `.nojekyll`. Pull requests and pushes to `main` build and verify the site. After a release, the deployment job verifies the published ZIP against `SHA256SUMS` and deploys it to [GitHub Pages](https://transductive.github.io/lakecursor/).

To publish a guide or design update between releases, run **Field guide and Java SDK** on `main`. Set `release_tag` to the published version matching the checkout and enable `refresh_from_main`. This builds the site with Javadocs from the checksum-verified SDK and checks the links before deploying. The release assets and container images stay unchanged.

Leave `refresh_from_main` off to deploy the exact archived site, including when restoring a previous release. The automatic release workflow uses this default.

Run `mise run package` to build the SDK, site and Linux amd64 image locally. The task probes a temporary container on an ephemeral loopback port and writes `dist/SHA256SUMS`. Nothing is published.

The [release workflow](../.github/workflows/release.yml) runs on version tags whose commit is on `main`. It reuses successful server and SDK checks from a push to `main` at the exact tagged commit. It waits up to 15 minutes for checks in progress, then runs any unverified suite on the tag. A missing or expired SDK and guide artifact also triggers a fresh package build. To avoid waiting, push the tag after both workflows pass on `main`.

Every release checks the tag against the Rust package, lockfile and Maven versions, builds and tests Linux images for AMD64 and ARM64, and publishes them to GHCR. Each GitHub Release includes the Linux AMD64 server image, SDK, site and `SHA256SUMS`. The release uses the matching entry in [CHANGELOG.md](../CHANGELOG.md).
