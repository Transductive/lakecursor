# Lakecursor v0.0.2 engineering plan

Base: v0.0.1 (e71aede). Scope: internal refactoring, correctness, build reliability and regression coverage.

## Architecture worth keeping

- One writer owns the event log and projection for each deployment. This is a good fit for an embedded metadata service and is important for deduplication and consistent retention.
- Rust already has a storage plugin boundary, shared ingestion across JSON, Protobuf and gRPC, and a single lag calculation used by the dashboard, lineage and OTEL.
- Engine-specific Java wrappers, common Flink/Spark observers, and the version-specific connector adapters are the right boundaries. Native sources, query objects and checkpoint serialization belong to their engines.
- Keep the four thin, independent reader JARs, the optional gRPC JAR, the Rust scratch image, and mise delegating automation to cargo xtask.

## P0 — Storage correctness

### 1. Make append, rollover and recovery explicit

**Finding:** [SQL append](src/store/sql.rs) uses a transactional path and a PostgreSQL fast path. The latter writes both rows in an autocommitted statement when cached allocation is more than 262,144 bytes below the cap. Valid reports can be up to 1 MiB by default and the limit is configurable. A large append can therefore cross the threshold and only then open a cleanup transaction. If cleanup cannot fit protected state, the insertion has already committed. This is a code-path finding; reproduce it before changing the implementation.

- [ ] Characterize accepted, duplicate, conflicting, oversized and capacity-rejected reports using the same scenarios against all three storage engines.
- [ ] Make the write/rollover/recovery boundary explicit. The sequence, cached allocation, durable state and visible projection must advance together. Begin with the safe transaction path; retain a faster path only if its bound and failure behavior are demonstrated.
- [ ] Ensure any failed mutating operation has a defined rollback or fail-stop behavior, including cleanup and dataset-view writes. Add fault cases around state persistence, commit, cache refresh and projection publication.
- [ ] Test reported size near the cap, including one maximum-size accepted report, cap rejection, retry and restart.
- [ ] Retain recovery state from v0.0.1 with an explicit stored-state version and compatibility fixture. Review sequence reuse after clearing all history, including pagination and eviction boundaries.

### 2. Make storage policy independent of storage mechanics

[retention.rs](src/retention.rs), [memory.rs](src/store/memory.rs) and [sql.rs](src/store/sql.rs) each participate in lifecycle decisions. Age eligibility is duplicated between Arrow and SQL. The SQL path also has its own selection and physical compaction logic.

- [ ] Extract pure retention/eviction decisions and common report identity/conflict rules. Leave Arrow scans, SQL transactions, compression and compaction in the backend implementations.
- [ ] Establish a shared backend conformance suite covering manual clearing, age cutoff, oldest-first, UI_BEHAVIOR, surviving pointers, missing ancestry, idempotence and restart where applicable. Use injectable time in these tests.
- [ ] Bound and measure long-lived and in-flight metadata. The configured memory budget currently counts Arrow report buffers; Model, the retry index and DataFusion temporary memory sit outside it. Table heads and reader positions survive cleanup, so an unbounded number of distinct reader/table identities can grow protected state indefinitely. The writer also has a 256-command queue and awaits admission after the request is decoded, so large reports and concurrent waiting callers can consume substantial additional memory. Measure this under the existing 10,000-reader benchmark, identity churn and maximum-size report bursts, then define bounded admission and protected-state saturation behavior. Preserve the existing idle-reader pointer rule and unknown lag semantics.
- [ ] Measure PostgreSQL relation allocation separately from WAL and temporary compaction overhead. Document the budget precisely. Keep the current physical repack behavior until a smaller, tested approach is justified.

## P1 — Rust boundaries and read paths

### 3. Separate transport, projection and query responsibilities

[model.rs](src/model.rs) combines protocol normalization, model structs, graph validation, lag traversal, reader run handling, and the projection update. [store.rs](src/store.rs) combines the mailbox/actor, backend interface, admin preview lifecycle, and JSON presentation. [retention.rs](src/retention.rs) mixes policy with SQL-specific archive maintenance.

- [ ] Organize by responsibilities, e.g. protocol validation, domain projection, lineage/lag, storage writer and queries. Use enums for validated internal event variants and share domain transitions. Preserve the generated protobuf contract and existing JSON mapping at the boundary.
- [ ] Move the SQL-specific retention implementation alongside the SQL backend. Narrow the backend trait to operations that genuinely vary by storage engine. Define typed admin commands and results, with rendering at the HTTP boundary.
- [ ] Profile the writer critical section and dashboard/OTEL reads before changing locking. Memory usage aggregation runs DataFusion on the writer mailbox; SQL compaction and large history reads also occupy the single writer. Measure ingestion latency with Storage open during a large rollover. Move read-only work to immutable snapshots or a separate bounded query task where measured contention warrants it.
- [ ] Use the shared lag calculation as the source of truth. Measure repeated ancestry walks across large reader populations before considering bounded memoization. Keep processing and checkpoint lag independent.
- [ ] Add graceful shutdown/draining tests around the writer, HTTP/gRPC servers and OTEL export. Add structured diagnostics for storage rollback, queue pressure and retention without introducing reader heartbeats.

## P1 — Java SDK internal design

### 4. Share delivery and report construction through composition

[LakecursorClient.java](apache-flink/apache-iceberg/common/src/main/java/io/transductive/lakecursor/LakecursorClient.java), [HudiFlinkReporter.java](apache-flink/apache-hudi/common/src/main/java/io/transductive/lakecursor/HudiFlinkReporter.java) and [SparkObserver.java](apache-spark/common/src/main/java/io/transductive/lakecursor/SparkObserver.java) each implement a bounded single-worker executor. The two Spark report builders and two Flink reporters construct similar envelopes with string-keyed maps. The optional gRPC codec looks up fields dynamically by schema descriptor.

- [ ] Extract an internal ordered delivery worker with common queue, shutdown, exception isolation, injectable transport/clock, and explicit accepted/dropped outcomes. Let each connector own its required retry, head/offset and checkpoint semantics.
- [ ] Make sender close ownership deterministic. Flink close currently closes the transport after a timed executor drain even if an interrupted call is still running; Spark closes it in the executor termination hook. Cover queue full, slow transport, failed delivery, shutdown and restart without blocking a source coordinator.
- [ ] Introduce small immutable Java report records/builders and a shared envelope factory. Encode them to the existing HTTP JSON and optional Protobuf representations at the boundary. Preserve valid zero vs absent optional fields and test parity for all four adapters. Keep protobuf/gRPC dependencies out of the thin JARs.
- [ ] Audit recovery after partial delivery or dropped reports. Confirm the same event ID and payload are retried when delivery is uncertain. Ensure truthful positions and lag when observations are missing. Preserve the best-effort nature of the add-on.
- [ ] Keep connector-private access behind Iceberg120Adapter/IcebergPlans, Hudi120Adapter and the Spark version adapters. Add explicit compatibility tests that force an unavailable private field or unsupported offset while the native job continues. Avoid putting version-dispatch reflection in the common layer.
- [ ] Centralize Maven plugin versions, common Javadoc/test configuration, engine properties and dependency management. Keep version-specific dependencies next to each concrete adapter. Test output JAR contents, Javadocs, optional transport and the native restore/remove-wrapper contract.

## P1 — CI/CD and local development

### 5. Build and promote one release candidate

Current CI verifies the PR, verifies main, dispatches native GHCR image builds, and repeats server/SDK checks plus a container build/smoke on tag publication. The previous release also required a second PR because Compose embedded the image build's commit SHA. v0.0.1 experienced two Maven Central HTTP 429 failures that recovered on retry.

- [ ] Pin the Rust compiler consistently for native CI and container builds, together with Maven/JDK and relevant build image inputs. Today CI runs rustup update stable and Docker uses a floating rust:1-bookworm base. Keep SHA-pinned GitHub actions and automate reviewed dependency updates separately.
- [ ] Consolidate reusable setup and build/test jobs, with a single adapter inventory shared by xtask, packaging and CI. Keep mise as the public task interface.
- [ ] Unify the Maven dependency cache approach for the native smoke jobs, the SDK packaging container and pipeline builds. Scope caches by toolchain/POMs and platform; reduce duplicate downloads; retry only transient download/build-infrastructure failures with a bounded backoff. A failing test should remain visible. Track cache hit rate and CI duration.
- [ ] Build the release candidate on trusted main/tag provenance. Associate each server, reader archive, site and architecture image with the same source commit and checksums. Smoke the exact release images, publish multi-platform manifests, then promote version and latest tags and release downloads from the tested artifacts.
- [ ] Remove the self-referencing Compose SHA dance. Design a release-versioned, pull-only Compose file generated or resolved from tested image tags/digests. Test it anonymously on a clean project. The source-build Compose overlay remains available.
- [ ] Keep external contributor approval, CODEOWNERS, PR-to-main requirements and required checks effective during workflow changes. Plan the transition of required check names with the repository ruleset. Avoid privileged PR workflows and PR-supplied artifacts entering the publication path.
- [ ] Improve local/CI parity. Native Windows Cargo currently needs the GNU C compiler for zstd/SQLite; Docker is the existing supported path. Make the prerequisite check actionable and verify that mise/xtask commands work on the supported developer platforms.

## P2 — Frontend and tests

### 6. Make the existing UI easier to change

[static/lineage.js](static/lineage.js) is roughly 1,200 non-blank lines inside one controller, covering graph layout, DOM/SVG rendering, selection, pan/zoom/drag and polling. Keep the existing visual design and dependency-free UI.

- [ ] Extract pure graph layout, client position selection and geometry functions, isolate render/update and interaction state, and give polling/cancellation a single owner.
- [ ] Share formatting, fetch/error and explicit-view signaling with app.js/storage.js where they already overlap. Test dataset switching, stale requests, live pointer movement, fit/latest, dragging, tags/divergence and unknown history. Preserve keyboard focus and reduced-motion behavior.
- [ ] Split tests/service.rs by domain (protocol, graph, retention, persistence, telemetry and deployment), sharing a fixture builder rather than repeating report setup. Preserve all existing assertions and add only regression cases tied to the refactor.
- [ ] Expose fast unit checks separately from storage/engine/container integration checks. Keep the five real streaming cases and native Flink restore tests.

## Suggested PR sequence

| PR | Deliverable | Gate |
| --- | --- | --- |
| 1 | Backend conformance, transactional write and recovery | All three backends; forced cap failure; old state fixture |
| 2 | Domain and storage separation | No protocol/lag regression; benchmark memory and latency |
| 3 | Shared Java delivery, typed reports and version adapters | All four integration suites; restore without wrapper; thin JAR checks |
| 4 | CI, Maven and release artifact reuse | Seven required checks; AMD64/ARM64 smoke; anonymous clean pull |
| 5 | UI decomposition and test organization | Same UI and API behavior; interaction regressions |
| 6 | v0.0.2 release | Verified archives, versioned images and field guide from tested source |

## Release bar

- Existing v1 wire contract, Java call sites, Flink checkpoint restore and Spark query semantics survive the refactor.
- Reports remain reader-only. Processing lag is primary; checkpoint lag is optional. A reader never pins its ancestry.
- All supported connector/version combinations pass the current real-engine suites.
- Verify the same release image in smoke and distribution, with clean pull-only Compose and a published SDK checksum.
- Compare RSS and ingestion p50/p95 against the v0.0.1 benchmark at 10,000 readers. Avoid a material regression in memory use, service size or latency.
- Keep one concise changelog for internal improvements and corrected failure behavior.

## Scope exclusions

New table formats, engine versions, public API expansion, producer monitoring, heartbeats, auth redesign, a frontend framework migration and a database replacement are outside the refactor release.
