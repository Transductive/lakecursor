# Storage and eviction

Open **Storage** to see the 50 MB cap, allocated bytes, the actual oldest report per table, and the last size-based rollover. **Activity** lets you start at either end and browse beyond the latest 100 reader reports. The available history uses receipt time. It can contain gaps after selective cleanup and can be shorter than the configured retention period.

The storage budget is a positive integer in decimal MB. The backend determines what counts toward it.

- **Memory** counts the used Arrow buffers, including the open batch, sequence numbers, receipt times, event IDs, dataset names, Protobuf bodies and offsets. Rust keeps the reader projection and retry lookup separately. Allow extra RAM for those, reserved capacity, the executable and temporary SQL work. DataFusion queries a snapshot of the batches for the Storage panel. A batch closes at 512 reports or approximately 48 kB. By default, Lakecursor evicts the oldest complete batches at capacity until usage falls to 95% or less.
- **PostgreSQL** counts all five Lakecursor tables, their indexes and TOAST. **SQLite** counts the dedicated database file. Allow extra space for temporary copies during migration or repacking, journals, WAL and unrelated database objects.

## Choose the eviction order

`LAKECURSOR_EVICTION_POLICY=OLDEST_FIRST` is the default. It ignores UI activity. To favor tables people open, set `LAKECURSOR_EVICTION_POLICY=UI_BEHAVIOR` and restart. This only changes which reports go first under capacity pressure.

1. Tables nobody has opened lose history first.
2. Tables viewed less recently lose history before more recently viewed ones.
3. Within equal priority, including all never-viewed tables, receipt time and sequence break ties. Arrow batches containing multiple tables are filtered by row.

Opening a dataset explicitly, selecting a snapshot, or expanding a reader updates one server timestamp per table. The dashboard sends only the dataset name to `POST /api/v1/storage/view`. Opening the automatically selected default graph, polling, live refreshes and incoming reports do not update the timestamp. No user identifiers, sessions or click logs are stored. Only enable this on a trusted dashboard because a client able to call that endpoint can influence eviction order. The server rejects view writes when the option is off.

**Storage** shows **Last viewed** per table when enabled. The API returns `policy.eviction_policy` and `tables[].last_viewed_ms`. PostgreSQL and SQLite preserve these timestamps across restarts. In-memory mode resets them on restart. The configured age limits still apply to every table.

## See eviction in the demo

Set `LAKECURSOR_DEMO_STORAGE_BUDGET_MB=1` in the Compose `.env` and run `docker compose -f compose.tools.yaml --profile demo up -d --build`. To also test view priority set `LAKECURSOR_DEMO_EVICTION_POLICY=UI_BEHAVIOR`. These overrides apply only to the simulator. The simulated `orders-audit` reader stays on the first snapshot to demonstrate unknown lag after eviction. Its initial reports exceed 1 MB. Open [Storage](http://127.0.0.1:7879/?page=storage) to see how many reports were evicted, the last eviction and how far back Activity can go. The time window starts at receipt, so the simulated history loaded at startup initially spans just a few seconds. Remove the overrides to inherit the main settings.

`GET /api/v1/storage` exposes `engine`, `cap_bytes`, `allocated_bytes`, `oldest_ms`, `rolled_reports`, `last_roll_count` and `last_roll_ms`. Eviction counters exclude age expiry and manual cleanup. Memory mode also reports `arrow_batches`. Its per-table sizes exclude the three shared end offsets per batch (12 bytes).

## Change the limits

Add these settings to the Compose `.env` file in the repository root, then run `mise run up` to apply them.

```dotenv
LAKECURSOR_RETENTION_DAYS=7
LAKECURSOR_RETENTION_RULES='{"sales.orders":{"days":14,"consumers":{"orders-rollup":3}}}'
LAKECURSOR_STORAGE_BUDGET_MB=50
```

- Positive days only. Rules match exact dataset and consumer names across instances and references. Raw reports use the consumer override, then table rule, then global default. Age starts at receipt. Unpinned snapshot metadata follows the table rule.
- For persistent storage, Lakecursor enforces the size limit on startup and during ingestion and cleanup. When allocation exceeds the limit it first reclaims unused space, then rolls off reports in batches using the selected eviction policy, targeting about 5% free space. The cap takes precedence over all age rules. A rollover cancels outstanding cleanup previews.
- Age cleanup runs on startup and hourly. Persistent backends save a recovery snapshot and remove eligible reports in one transaction. Latest reader positions, branch/tag heads, cumulative totals and recent activity aggregates survive. Reader positions and pace samples never pin ancestry. Lakecursor retains a boundary marker when a parent link is pruned. If protected state plus one retained report cannot fit in the persistent database, the write fails with HTTP 507 or gRPC RESOURCE_EXHAUSTED. Increase the cap in that case.
- **Preview cleanup** counts raw reports matching table, consumer, type and age. Confirming clears just those IDs. A newer preview, scheduled cleanup, restart or two-minute timeout invalidates the token. Manual cleanup leaves graph state intact. Freed pages can be reused and allocated size may stay flat or grow when state is first saved.
- Clearing, rolling off or aging out an event removes its retry ID. Resubmitting it can count work twice. Size both limits for the retry horizon. Lakecursor never expires Iceberg snapshots itself.
- `GET /api/v1/storage` returns usage. Limit access to the administrative `POST /api/v1/storage/view`, `POST /api/v1/storage/preview` and `POST /api/v1/storage/clear` endpoints through a trusted gateway. The preview token prevents accidental selection changes and provides no authentication.

## On disk

Lakecursor stores each dataset name once in `lakecursor_datasets`, alongside its optional last view time. Each row in `lakecursor_events` holds a four-byte dataset key, a unique event ID, sequence, receipt time and original body length. SQL can count reports by table and look up retry IDs without decoding report bodies.

Rust writes each new Protobuf body to `lakecursor_hot`. Once at least 100 newer reports exist, Lakecursor moves a group of 100 older bodies into a Zstd-compressed batch in `lakecursor_payloads`. A batch can span datasets. Cleanup drops fully selected batches and rewrites only affected partial batches. On PostgreSQL, every 500th sequence also rebuilds the small recent-report table in the same transaction to reclaim space. The recovery snapshot in `lakecursor_state` uses Zstd-compressed JSON. These binary values use ordinary PostgreSQL `BYTEA` or SQLite `BLOB` columns. No database extension or client change is required.

**Storage** shows the actual allocation against the cap. The compression comparison covers report bodies only (`body_bytes` → `stored_body_bytes`), including bodies still stored individually. The table breakdown and cleanup previews count uncompressed bodies, event IDs and dataset keys (`report_bytes`). Shared compression, index pages and database overhead make disk savings different from those counts.

If you are upgrading from Lakewatch, review the [migration guide](migration.md). Back up all Lakecursor tables together before upgrading. First startup converts either the old JSON schema or the individual Protobuf schema in a transaction. Older releases cannot open the new format. Allow space for both versions during migration. The PostgreSQL role must own the tables for migration and be able to create temporary tables and truncate Lakecursor tables. Repacking holds an exclusive lock on the affected tables while copying back retained data. Use a dedicated SQLite file with full auto-vacuum, which Lakecursor enables at startup.

## Restart and recovery

For persistent storage, use one server per database. SQLite takes an exclusive lock and PostgreSQL uses a session advisory lock. Startup loads the last saved state and replays subsequent reports. Back up all five tables together. There is no multi-replica coordination. Restart the service after a database write failure to rebuild its view.
