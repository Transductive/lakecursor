# Reading the revision graph

In the Iceberg example, the reader has checkpointed snapshot **41**. Snapshot **42** appends 12 MB. Snapshot **43** rewrites existing files. Snapshot **44** appends another 8 MB and becomes the branch head.

| Last completed snapshot | Snapshots behind | Data behind |
| --- | ---: | ---: |
| 41 | 3 | 20 MB |
| 42 | 2 | 8 MB |
| 43 | 1 | 8 MB |
| 44 | 0 | 0 B |

Moving from **42** to **43** crosses a compaction. The reader is one snapshot closer to the head, but still has 8 MB to process. If the durable checkpoint still points to **41**, a restart may have to cover all three steps again. The numbers here are short labels for opaque IDs. In a real table the parent links determine the order.

## Reading Delta Lake commit versions

With a [Spark change feed](../apache-spark/delta-lake/v4.1.x/README.md), version **0** is a valid first position. Suppose an update produces a preimage and a postimage at version **8**. The reader advances to 8 after Spark finishes that version. If the log head is 10, the reader is two versions behind. Version distance measures commits, which can include metadata changes. **Seen** is the observation time. The graph does not guarantee old change rows are still readable.

## Reading a Hudi timeline

Select **analytics.clickstream** in the demo and use **Consumer** to follow either engine. Each node is a completed write boundary on the active timeline. The 17-digit identifier is the completion instant. Multiple writes that finish in the same millisecond share a boundary. The timeline uses `main` as its single reference.

If a write starts early and finishes late, follow completion order. The window stays in this order when another reader fills in older history. **Seen** is the observation time when the client supplied no UTC commit timestamp. Lakecursor leaves the commit time gap unknown in that case.

The [Spark listener](../apache-spark/apache-hudi/v3.5.x/README.md) reports completed batches and the Flink wrapper for [2.0](../apache-flink/apache-hudi/v2.0.x/README.md) or [2.1](../apache-flink/apache-hudi/v2.1.x/README.md) reports acknowledged splits. Both use observed links. Archived history may leave a gap. A count of completed writes alone cannot tell you how many bytes an incremental query still has to read.

## Reading the dashboard

**Processing lag** counts parent edges from the observed head to the last fully processed snapshot. The overview returns this position in `processed`, its time in `processed_ms` and its distance in `lag`. For older readers that only send checkpoints, the last checkpoint supplies the position until the first explicit processing completion. The `lag_source` field identifies `processed`, `checkpoint` or null. In-flight work alone leaves lag unknown.

**Checkpoint lag** measures distance from the last confirmed checkpoint to the same head. The API returns `checkpoint_lag: null` when the reader has never reported a checkpoint. Otherwise expand the reader and open **Checkpoint lag** to see the recovery position and distance. A reader can be fully caught up while its checkpoint is behind.

The commit time gap compares commit timestamps. For append readers, file, record and byte lag require counts on every outstanding append. Use the snapshot summary’s `operation`. A `replace` rewrite adds zero outstanding data but remains a physical revision. A `delete` or `overwrite` makes outstanding append totals unknown across that interval. When the operation is missing, Lakecursor counts the reported additions. A missing edge or position yields unknown lag. When a path reaches a link removed by Lakecursor retention, the API sets `lag.history_evicted` on the overview and `history_evicted` on the lineage pointer. Lag measurements are null and omitted from OTLP. The reader position stays visible. Reporting the missing links with new observation IDs or advancing the reader into known history restores the measurable lag. Local eviction alone never marks a snapshot expired or a branch diverged. A known position outside the head’s complete ancestry is marked diverged. The maximum excludes unknown values.

The table starts with the largest known byte lag. Expand any row to see the processed revision, in-flight position, expected next revision, head, and exact counts. Numeric headers sort by unrounded values. The blue bars compare bytes with the largest known value across all positions. The filter applies to the table, leaving the overall maximum unchanged.

- Byte sizes use decimal units (1 MB = 1,000,000 bytes). A dash means the value is unavailable. A measured zero displays as `0 B`.
- Time lag compares commit times. Head seen measures the age of the last reference observation. Every reader may have stopped polling, so zero lag only describes the last observed head.
- Pace compares logical bytes advanced at processing completions and bytes added at the head over a recent 30 second to 5 minute window. Catch-up time divides remaining bytes by positive net pace. Estimates are omitted for missing counts, replay, expired endpoints or a head or processing completion older than two minutes.
- Within a run, a processed position moving to a proven ancestor shows replay until the previous position is reached or passed. A new run starts fresh even when restoring an older savepoint.
- The JSON API retains raw counts, milliseconds, and its existing status field for compatibility. The dashboard uses measurements and positions.

## Dataset revision graph

Open **Datasets** and choose a dataset. The graph opens on a static view of the latest 100 distinct revision reports. Pick 10, 25, 50, 100, 250, or 500. The first view focuses on recent nodes. Use **Fit** to see the whole window, **Latest** to return to the head, or drag the minimap to navigate. Drag a node to arrange it locally. Moving a card never writes to the dataset. Reset, reload, or change the dataset or window to discard layout changes.

Select a revision for metadata or a branch or tag to jump to its pointer. Arrows follow reported parent relationships. A fork means multiple distinct children share a parent. A dashed incoming line means the parent is outside the loaded window or lacks a revision report. Unlinked nodes have no reported parent. The server uses only reported links. The Delta Spark listener supplies links between consecutive transaction log versions.

Use **Consumer** beside **Fit** to search readers by name, instance, branch or revision ID. Selecting a reader centers its marker and opens its details. If the pointer falls outside the loaded window, the graph expands to the last 500 revisions. Older pointers remain available in the inspector. **Fit** shows all loaded revisions and **Latest** returns to the newest ones.

The marker follows `current` when available and otherwise the last processed position. In-flight and expected next revisions do not reduce processing lag. The graph ignores heartbeat-only readers and does not show liveness. **Go live** polls every 1.5 seconds in the foreground and animates reported changes. **Pause** freezes this view. If reports arrive faster than polling, the graph may skip intermediate positions.

Use `GET /api/v1/lineage?dataset=sales.orders&limit=100` to read the same window. The limit is 1–500, ordered by commit time or earliest observation when no commit has been reported. References and consumers outside the window remain listed. Send optional `revision_type` on a commit or observation to label a node, for example `manifest`. The default labels are `snapshot` for Iceberg, `instant` for Hudi, `version` for Delta Lake and `revision` for other formats.

For a branch fork, send an observation with `observed_head: true`, a different `reference` and the shared `parent`. To display a tag, report the pointer explicitly.

```json
{
  "type": "reference.updated",
  "event_id": "orders-release-2026-12",
  "dataset": "sales.orders",
  "reference": "release",
  "reference_type": "tag",
  "revision": "92841"
}
```

New references default to branches. A tag can move through another explicit reference update. An observed branch head cannot advance a tag.
