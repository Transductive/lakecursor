import { fmt, clientKey, cursorLabel, groupPosition } from "./lineage-view.mjs";
import { readerPosition as position } from "./lineage-layout.mjs";

const utc = (t) =>
  new Date(t).toISOString().slice(0, 19).replace("T", " ") + " UTC";
const facts = (box, entries) =>
  box.items.push({ entries: entries.filter(([, v]) => v != null) });

function groupDetails(
  section,
  c,
  { topic: standalone, byId, queue },
  selection,
) {
  const info = c.kafka;
  const box = section("Kafka consumer group");
  box.name = c.consumer;
  box.caption = c.reference + " · " + info.topic;
  const anchor = info.anchors.find((item) => item.id === selection);
  facts(box, [
    ["Offset lag", info.lag],
    ...(standalone
      ? [
          ["Group state", c.group_state || "Unknown"],
          [info.stale ? "Last seen" : "Observed", fmt(c.last_seen_ms) + " UTC"],
          ...(queue
            ? []
            : [
                [
                  "Last covered sample",
                  anchor
                    ? fmt(byId.get(anchor.id).timestamp_ms) + " UTC"
                    : info.position,
                ],
              ]),
        ]
      : [
          [
            "Committed next",
            anchor ? cursorLabel(anchor) : groupPosition(info, standalone),
          ],
          ["Batch first written in", anchor?.snapshot, true],
          ["Table coverage", info.position],
          ["Last sample", info.stale ? "Stale" : "Observed"],
        ]),
  ]);
  const offsets = (p) => [
    "Partition " + p.partition,
    (p.committed ?? "Unknown") + " / " + (p.end ?? "Unknown"),
  ];
  if (standalone) {
    if (queue?.selected) {
      const part = queue.selected;
      const cursor = info.partitions.find(
        (p) => p.partition === part.partition,
      );
      facts(section("Partition " + part.partition), [
        ["Log start", part.earliest ?? "Unknown"],
        ["Committed next", cursor?.committed ?? "Unknown"],
        ["Log end (exclusive)", part.end ?? "Unknown"],
        ["Lag", info.stale ? "Stale" : (cursor?.lag ?? "Unknown")],
        ["Retention gap", cursor?.gap ?? "Unknown"],
      ]);
    }
    const partitionRows = (title, note, rows) =>
      Object.assign(section(title, rows.length), { note, rows });
    const visible = queue?.groups.find((g) => g.key === clientKey(c));
    const partitions = visible
      ? queue.page.map((part) => visible.cursors.get(part.partition) ?? part)
      : info.partitions;
    partitionRows(
      "Committed offsets",
      "Committed next / latest log end",
      partitions.map((p) => [
        offsets(p),
        ["Lag", info.stale ? "Stale" : (p.lag ?? "Unknown")],
        ...(p.gap && p.gap !== "0" ? [["Retention gap", p.gap]] : []),
      ]),
    );
  } else {
    const partition = section("Committed offsets", info.partitions.length);
    for (const p of info.partitions) facts(partition, [offsets(p)]);
  }
  if (info.anchors.length > 1) {
    const coverage = section("Partition positions", info.anchors.length);
    for (const item of info.anchors) {
      coverage.items.push({
        label: cursorLabel(item) + (item.pending ? " · Awaiting Iceberg" : ""),
        client: clientKey(c),
        id: item.id,
      });
    }
  }
}

function readerDetails(section, c, { data, positions }) {
  const box = section("Consumer pointer");
  box.name = c.consumer;
  box.caption = [
    [c.engine, c.spark_batch?.engine_version].filter(Boolean).join(" "),
    c.instance,
    c.reference,
  ]
    .filter(Boolean)
    .join(" · ");
  facts(box, [
    [
      c.lag_source === "checkpoint" ? "Processed (checkpoint)" : "Processed",
      c.processed,
      true,
    ],
    ["In flight", c.current || null, true],
    ["Expected next", c.next || null, true],
    [
      "Processing lag",
      c.history_evicted || c.position_expired ? "Unknown" : c.byte_lag,
    ],
    [
      "Head seen",
      c.head_observed_ms
        ? new Date(c.head_observed_ms)
            .toISOString()
            .slice(0, 19)
            .replace("T", " ") + " UTC"
        : null,
    ],
    ...(c.checkpoint_lag
      ? [
          ["Checkpoint", c.checkpoint, true],
          [
            "Checkpoint lag",
            c.checkpoint_lag.history_evicted
              ? "Unknown"
              : c.checkpoint_byte_lag,
          ],
        ]
      : []),
    ...(c.replay_until ? [["Replaying to", c.replay_until, true]] : []),
    ["Revisions behind", c.revisions_behind?.toLocaleString("en-US") ?? "—"],
  ]);
  if (c.spark_batch) {
    const b = c.spark_batch;
    const batch = section("Spark micro-batch", b.batch_id);
    const rate = (n) =>
      n == null
        ? null
        : n.toLocaleString("en-US", { maximumSignificantDigits: 4 }) +
          " rows/s";
    facts(batch, [
      [
        data.format.toLowerCase() === "hudi"
          ? "End instant"
          : data.format === "Delta Lake"
            ? "Through _commit_version"
            : "End snapshot",
        b.revision,
        true,
      ],
      [
        "File position",
        b.file_position == null
          ? null
          : b.file_position +
            (b.added_files == null ? "" : " of " + b.added_files),
      ],
      ["Input rows", b.input_rows?.toLocaleString("en-US")],
      [
        "Trigger duration",
        b.duration_ms == null
          ? null
          : b.duration_ms.toLocaleString("en-US") + " ms",
      ],
      ["Input rate", rate(b.input_rows_per_second)],
      ["Processing rate", rate(b.processed_rows_per_second)],
    ]);
  }
  if (c.split_progress) {
    const p = c.split_progress;
    const workers = section(
      "Source workers",
      p.finished + "/" + p.total + " splits",
    );
    workers.items.push({ text: "Through " + p.revision });
    for (const w of p.workers) {
      const active = w.split > 0;
      facts(workers, [
        ["Worker " + w.subtask, w.completed + " finished"],
        ...(active ? [["Split " + w.split, w.current, true]] : []),
        ...(w.last_split
          ? [["Last · " + w.last_split, w.last_finished, true]]
          : []),
      ]);
    }
  }
  if (c.position_expired)
    box.items.push({
      text: "Last processed revision expired. Processing lag is unknown.",
    });
  if (
    c.checkpoint_expired &&
    (!c.position_expired || c.processed !== c.checkpoint)
  )
    box.items.push({
      text: "Checkpoint revision expired. Resume may require a new starting point.",
    });
  if (c.history_evicted)
    box.items.push({
      text: "Lag unknown. Lakecursor evicted part of the revision history. The last reported pointer is preserved.",
    });
  if (c.diverged)
    box.items.push({ text: "Processed revision outside branch ancestry" });
  if (!positions.has(position(c)))
    box.items.push({
      text: position(c)
        ? "Position outside loaded revisions"
        : "No position reported",
    });
}

function batchDetails(section, batch) {
  const box = section(
    batch.pending ? "Awaiting Iceberg" : "Kafka offset range",
  );
  box.name = batch.topic;
  box.caption = batch.cluster;
  facts(box, [
    ...(batch.pending
      ? [
          ["Materialization", "Awaiting Iceberg commit"],
          ["Storage tier", "Unknown"],
        ]
      : []),
    ["Log window", batch.retention],
    ["First written in", batch.snapshot, true],
    ["Snapshot", batch.historical ? "Expired" : null],
    ["AutoMQ commit", batch.commit],
    [
      "Materialization lag",
      batch.lag == null ? "Unknown" : batch.lag + " offsets",
    ],
    [
      "Watermark",
      batch.pending
        ? null
        : batch.watermark == null
          ? "Unknown"
          : new Date(batch.watermark).toISOString(),
    ],
  ]);
  const range = section("Partition ranges", batch.partitions.length);
  for (const p of batch.partitions)
    facts(range, [[`Partition ${p.partition}`, `${p.start} → ${p.end}`]]);
  if (!batch.partitions.length)
    range.items.push({ text: "Offset evidence unavailable" });
  range.items.push({ text: "Exclusive end offsets" });
}
function pollDetails(section, n, data) {
  const box = section("Log end sample");
  box.name = data.topic;
  box.caption = data.cluster + " · " + utc(n.timestamp_ms);
  box.items.push({
    text: "A group marks the latest sample its committed offsets cover on every selected partition.",
  });
  const ranges = section("Partition offsets", n.partitions.length);
  ranges.note = "Log start → exclusive log end";
  ranges.rows = n.partitions.map((p) => [
    [
      "Partition " + p.partition,
      (p.earliest ?? "Unknown") + " → " + (p.end ?? "Unknown"),
    ],
  ]);
}
function revisionDetails(section, n, { positions, byId }, selection) {
  const box = section(
    n.kind[0].toUpperCase() + n.kind.slice(1),
    n.children > 1 ? "Fork · " + n.children + " children" : undefined,
  );
  box.code = n.id;
  box.caption =
    (n.committed ? "Committed " : "Observed ") + utc(n.timestamp_ms);
  facts(box, [
    ["Parent", n.parent || (n.root ? "Root" : "Unknown"), !!n.parent],
    ["Operation", n.operation || null],
    ...(n.expired ? [["Revision", "Expired"]] : []),
    ["Size", n.size],
    ["Records", n.records],
    ["Files", n.files],
  ]);
  if (n.operation === "replace")
    box.items.push({ text: "File rewrite · adds no work to append lag" });
  if (n.parent && !positions.has(n.parent))
    box.items.push({ text: "Parent outside loaded revisions" });
  for (const [id, node] of byId) {
    if (node.materialization?.snapshot !== selection) continue;
    const batch = section("AutoMQ offset batch");
    batch.items.push({ label: node.materialization.topic + " ↗", id });
    for (const p of node.materialization.partitions)
      facts(batch, [[`Partition ${p.partition}`, `${p.start} → ${p.end}`]]);
    if (!node.materialization.partitions.length)
      batch.items.push({ text: "Offset evidence unavailable" });
  }
}
function materializationDetails(section, data) {
  for (const topic of data.table_topics || []) {
    const meta = section("Kafka metadata", topic.topic);
    facts(meta, [
      [
        "Materialization lag",
        topic.lag == null ? "Unknown" : `${topic.lag} offsets`,
      ],
      ["S3 upload boundary", "Unknown"],
    ]);
    for (const p of topic.boundaries || []) {
      meta.items.push({ partition: p.partition });
      facts(meta, [
        ["Log start", p.earliest ?? "Unknown"],
        ["Next for Iceberg", p.materialized ?? "Unknown"],
        ["Log end", p.head ?? "Unknown"],
      ]);
    }
    meta.items.push({
      text: "Log start is inclusive. Range ends and committed positions are next offsets. Cache residency is independent of Iceberg commits.",
    });
    const bytes = (value) => {
      if (value == null) return "Unknown";
      let unit = 0;
      while (value >= 1024 && unit < 4) {
        value /= 1024;
        unit++;
      }
      return `${value.toLocaleString("en-US", { maximumFractionDigits: 1 })} ${["B", "KiB", "MiB", "GiB", "TiB"][unit]}`;
    };
    for (const broker of topic.broker_cache || []) {
      const stale = data.as_of_ms - broker.observed_ms > broker.stale_after_ms;
      const cache = section("Broker cache", broker.broker);
      const samples = (hit, miss) =>
        `${hit?.toLocaleString("en-US") ?? "?"} hit / ${miss?.toLocaleString("en-US") ?? "?"} miss`;
      facts(cache, [
        ["WAL cache", bytes(broker.wal_cache_bytes)],
        ["Block cache", bytes(broker.block_cache_bytes)],
        ["Log read samples", samples(broker.log_hits, broker.log_misses)],
        ["Block read samples", samples(broker.block_hits, broker.block_misses)],
        ["Sample", stale ? "Stale" : fmt(broker.observed_ms) + " UTC"],
      ]);
      cache.items.push({ text: "Broker-wide measurements" });
    }
  }
}

export function inspectorDetails(graph, { id, client }) {
  const sections = [];
  function section(title, count) {
    const box = { title, count, items: [] };
    sections.push(box);
    return box;
  }
  const c = graph.graphClients.find((c) => clientKey(c) === client);
  const node = graph.byId.get(id);
  if (c?.kafka) groupDetails(section, c, graph, id);
  else if (c) readerDetails(section, c, graph);
  else if (graph.queue) {
    const { data, queue } = graph;
    const part = queue.selected;
    const box = section(part ? "Partition " + part.partition : "Kafka topic");
    box.name = data.topic;
    box.caption =
      data.cluster +
      " · " +
      (data.stale ? "Stale" : utc(data.revisions[0].timestamp_ms));
    if (part) {
      facts(box, [
        ["Log start", part.earliest ?? "Unknown"],
        ["Log end (exclusive)", part.end ?? "Unknown"],
      ]);
      for (const group of queue.groups) {
        const cursor = group.cursors.get(part.partition);
        box.items.push({ client: group.key, label: group.client.consumer });
        facts(box, [
          ["Committed next", cursor?.committed ?? "Unknown"],
          [
            "Lag",
            group.client.kafka.stale ? "Stale" : (cursor?.lag ?? "Unknown"),
          ],
        ]);
      }
    } else {
      facts(box, [
        ["Partitions", data.partition_ids.length],
        ["Consumer groups", queue.groups.length],
      ]);
      box.items.push({
        text: queue.tail
          ? "Each queue shows the last " +
            queue.tail.toLocaleString("en-US") +
            " offsets or the retained range, whichever is shorter. An arrow marks a commit before the window. Select a marker for the exact offset."
          : "Each queue runs from log start to exclusive log end. Select a marker to inspect the group’s committed next offset.",
      });
      const rows = queue.page;
      Object.assign(section("Partition offsets", rows.length), {
        note: "Log start → exclusive log end",
        rows: rows.map((p) => [
          [
            "Partition " + p.partition,
            (p.earliest ?? "Unknown") + " → " + (p.end ?? "Unknown"),
          ],
        ]),
      });
    }
  } else if (node?.materialization) batchDetails(section, node.materialization);
  else if (node && graph.topic) pollDetails(section, node, graph.data);
  else if (node) revisionDetails(section, node, graph, id);
  materializationDetails(section, graph.data);
  return sections;
}
export function inspectorLinks(
  { topic: standalone, data, graphClients, positions, byId, queue },
  { id: selection, client: selectedClient },
) {
  const title = standalone
    ? "Topic head"
    : data.format.toLowerCase() === "hudi"
      ? "Timeline"
      : data.format === "Delta Lake"
        ? "Transaction log"
        : "Branches & tags";
  const pointers = queue
    ? []
    : data.references.map((r) => {
        const label = standalone
          ? fmt(byId.get(r.head).timestamp_ms) + " UTC"
          : r.head;
        const disabled = !positions.has(r.head);
        return {
          id: r.head,
          name: r.name,
          kind: r.kind,
          selected: r.head === selection,
          icon: standalone ? "branch" : r.kind,
          label,
          disabled,
          title:
            r.kind +
            " · " +
            r.name +
            " → " +
            label +
            (disabled ? " · Outside loaded revisions" : ""),
          detail: disabled ? "Outside window" : null,
        };
      });
  const consumers = graphClients.map((c) => {
    const key = clientKey(c),
      id = position(c);
    const detail = [
      c.kafka ? c.kafka.topic : c.instance,
      c.kafka
        ? groupPosition(c.kafka, standalone)
        : !id
          ? "No position"
          : !positions.has(id)
            ? "Outside window"
            : c.position_expired
              ? "Expired"
              : c.current
                ? "Processing"
                : "Processed",
    ]
      .filter(Boolean)
      .join(" · ");
    const title = [
      c.consumer,
      c.engine,
      c.instance,
      c.reference,
      c.kafka ? groupPosition(c.kafka, standalone) : id,
    ]
      .filter(Boolean)
      .join(" · ");
    return {
      client: key,
      kind: c.kafka ? "client kafka-client" : "client",
      selected: key === selectedClient,
      engine: c.engine,
      name: c.consumer,
      detail,
      title,
      label: c.kafka ? c.kafka.lag : id || "—",
    };
  });
  return [
    ...(queue
      ? []
      : [{ title, rows: pointers, empty: "No references reported" }]),
    {
      title: standalone ? "Consumer groups" : "Consumers",
      rows: consumers,
      empty: "No consumer positions",
    },
  ];
}
