import {
  el,
  icon,
  project,
  fmt,
  clientKey,
  cursorLabel,
  groupPosition,
} from "./lineage-view.mjs";
import { readerPosition as position } from "./lineage-layout.mjs";

export function renderInspector(
  panel,
  {
    data,
    positions,
    byId,
    graphClients,
    selection,
    selectedClient,
    select,
    focusClient,
  },
) {
  const standalone = data.format === "Kafka";
  const sections = [];
  function section(title, count) {
    const box = el("section"),
      h = el("h3", null, title);
    if (count !== undefined) h.append(el("span", null, count));
    box.append(h);
    sections.push(box);
    return box;
  }
  function factList(entries) {
    const dl = el("dl");
    for (const [name, value, link] of entries) {
      if (value === undefined || value === null) continue;
      const dd = el("dd");
      if (link && positions.has(value)) {
        const b = el("button", null, value);
        b.onclick = () => select(value);
        dd.append(b);
      } else dd.textContent = value || "—";
      dl.append(el("dt", null, name), dd);
    }
    return dl;
  }
  function facts(box, entries) {
    box.append(factList(entries));
  }
  // A live topic can have hundreds of partition rows. Keep their layout
  // and text nodes while the values change, including when following a group.
  function partitionRows(title, note, rows) {
    const prior = panel.children[sections.length];
    const reuse =
      prior?.dataset.partitions === title &&
      prior.childElementCount === rows.length + 2;
    const box = reuse ? prior : section(title, rows.length);
    if (reuse) sections.push(box);
    else {
      box.dataset.partitions = title;
      box.append(el("p", null, note));
    }
    for (const [i, entries] of rows.entries()) {
      if (!reuse) {
        facts(box, entries);
        continue;
      }
      const dl = box.children[i + 2];
      const values = entries.flat();
      if (dl.childElementCount !== values.length) {
        dl.replaceWith(factList(entries));
        continue;
      }
      for (const [j, value] of values.entries()) {
        const text = dl.children[j].firstChild;
        if (text.data !== value) text.data = value;
      }
    }
  }
  const c = graphClients.find((c) => clientKey(c) === selectedClient);
  function groupDetails() {
    const info = c.kafka;
    const box = section("Kafka consumer group");
    box.append(
      el("strong", "revision-name", c.consumer),
      el("p", null, `${c.reference} · ${info.topic}`),
    );
    const anchor = info.anchors.find((item) => item.id === selection);
    facts(box, [
      ["Offset lag", info.lag],
      ...(standalone
        ? [
            ["Group state", c.group_state || "Unknown"],
            [
              info.stale ? "Last seen" : "Observed",
              fmt(c.last_seen_ms) + " UTC",
            ],
            [
              "Last covered sample",
              anchor
                ? fmt(byId.get(anchor.id).timestamp_ms) + " UTC"
                : info.position,
            ],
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
      partitionRows(
        "Committed offsets",
        "Committed next / latest log end",
        info.partitions.map((p) => [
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
        const button = el(
          "button",
          "lineage-row client",
          cursorLabel(item) + (item.pending ? " · Awaiting Iceberg" : ""),
        );
        button.onclick = () => focusClient(clientKey(c), item.id);
        coverage.append(button);
      }
    }
  }

  function readerDetails() {
    const box = section("Consumer pointer");
    box.append(
      el("strong", "revision-name", c.consumer),
      el(
        "p",
        null,
        [
          [c.engine, c.spark_batch?.engine_version].filter(Boolean).join(" "),
          c.instance,
          c.reference,
        ]
          .filter(Boolean)
          .join(" · "),
      ),
    );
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
      workers.append(el("p", null, "Through " + p.revision));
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
      box.append(
        el(
          "p",
          null,
          "Last processed revision expired. Processing lag is unknown.",
        ),
      );
    if (
      c.checkpoint_expired &&
      (!c.position_expired || c.processed !== c.checkpoint)
    )
      box.append(
        el(
          "p",
          null,
          "Checkpoint revision expired. Resume may require a new starting point.",
        ),
      );
    if (c.history_evicted)
      box.append(
        el(
          "p",
          null,
          "Lag unknown. Lakecursor evicted part of the revision history. The last reported pointer is preserved.",
        ),
      );
    if (c.diverged)
      box.append(el("p", null, "Processed revision outside branch ancestry"));
    if (!positions.has(position(c)))
      box.append(
        el(
          "p",
          null,
          position(c)
            ? "Position outside loaded revisions"
            : "No position reported",
        ),
      );
  }

  function batchDetails() {
    const batch = byId.get(selection).materialization;
    const box = section(
      batch.pending ? "Awaiting Iceberg" : "Kafka offset range",
    );
    box.append(
      el("strong", "revision-name", batch.topic),
      el("p", null, batch.cluster),
    );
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
      range.append(el("p", null, "Offset evidence unavailable"));
    range.append(el("p", null, "Exclusive end offsets"));
  }

  function pollDetails() {
    const n = byId.get(selection);
    const box = section("Log end sample");
    box.append(
      el("strong", "revision-name", data.topic),
      el(
        "p",
        null,
        data.cluster +
          " · " +
          new Date(n.timestamp_ms)
            .toISOString()
            .slice(0, 19)
            .replace("T", " ") +
          " UTC",
      ),
      el(
        "p",
        null,
        "A group marks the latest sample its committed offsets cover on every selected partition.",
      ),
    );
    partitionRows(
      "Partition offsets",
      "Log start → exclusive log end",
      n.partitions.map((p) => [
        [
          "Partition " + p.partition,
          (p.earliest ?? "Unknown") + " → " + (p.end ?? "Unknown"),
        ],
      ]),
    );
  }

  function revisionDetails() {
    const n = byId.get(selection);
    const box = section(
      n.kind[0].toUpperCase() + n.kind.slice(1),
      n.children > 1 ? "Fork · " + n.children + " children" : undefined,
    );
    box.append(
      el("code", "revision-name", n.id),
      el(
        "p",
        null,
        (n.committed ? "Committed " : "Observed ") +
          new Date(n.timestamp_ms)
            .toISOString()
            .slice(0, 19)
            .replace("T", " ") +
          " UTC",
      ),
    );
    facts(box, [
      ["Parent", n.parent || (n.root ? "Root" : "Unknown"), !!n.parent],
      ["Operation", n.operation || null],
      ...(n.expired ? [["Revision", "Expired"]] : []),
      ["Size", n.size],
      ["Records", n.records],
      ["Files", n.files],
    ]);
    if (n.operation === "replace")
      box.append(el("p", null, "File rewrite · adds no work to append lag"));
    if (n.parent && !positions.has(n.parent))
      box.append(el("p", null, "Parent outside loaded revisions"));
    for (const [id, node] of byId) {
      if (node.materialization?.snapshot !== selection) continue;
      const batch = section("AutoMQ offset batch");
      const button = el(
        "button",
        "lineage-row",
        node.materialization.topic + " ↗",
      );
      button.onclick = () => select(id);
      batch.append(button);
      for (const p of node.materialization.partitions)
        facts(batch, [[`Partition ${p.partition}`, `${p.start} → ${p.end}`]]);
      if (!node.materialization.partitions.length)
        batch.append(el("p", null, "Offset evidence unavailable"));
    }
  }

  if (c?.kafka) groupDetails();
  else if (c) readerDetails();
  else if (byId.get(selection)?.materialization) batchDetails();
  else if (standalone && byId.has(selection)) pollDetails();
  else if (byId.has(selection)) revisionDetails();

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
      meta.append(el("p", "partition-label", `Partition ${p.partition}`));
      facts(meta, [
        ["Log start", p.earliest ?? "Unknown"],
        ["Next for Iceberg", p.materialized ?? "Unknown"],
        ["Log end", p.head ?? "Unknown"],
      ]);
    }
    meta.append(
      el(
        "p",
        null,
        "Log start is inclusive. Range ends and committed positions are next offsets. Cache residency is independent of Iceberg commits.",
      ),
    );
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
      cache.append(el("p", null, "Broker-wide measurements"));
    }
  }
  const pointers = section(
    standalone
      ? "Topic head"
      : data.format.toLowerCase() === "hudi"
        ? "Timeline"
        : data.format === "Delta Lake"
          ? "Transaction log"
          : "Branches & tags",
    data.references.length,
  );
  for (const r of data.references) {
    const b = el(
      "button",
      "lineage-row " + r.kind + (r.head === selection ? " selected" : ""),
    );
    const name = el("span");
    name.append(el("b", null, r.name));
    const label = standalone
      ? fmt(byId.get(r.head).timestamp_ms) + " UTC"
      : r.head;
    b.append(
      icon(standalone ? "branch" : r.kind),
      name,
      el("code", null, label),
    );
    b.disabled = !positions.has(r.head);
    b.title =
      r.kind +
      " · " +
      r.name +
      " → " +
      label +
      (b.disabled ? " · Outside loaded revisions" : "");
    if (b.disabled) name.append(el("small", null, "Outside window"));
    b.onclick = () => select(r.head);
    pointers.append(b);
  }
  if (!data.references.length)
    pointers.append(el("p", null, "No references reported"));
  const consumers = section(
    standalone ? "Consumer groups" : "Consumers",
    graphClients.length,
  );
  for (const c of graphClients) {
    const key = clientKey(c),
      id = position(c);
    const b = el(
      "button",
      "lineage-row client" +
        (c.kafka ? " kafka-client" : "") +
        (key === selectedClient ? " selected" : ""),
    );
    const name = el("span");
    name.append(
      el("b", null, c.consumer),
      el(
        "small",
        null,
        [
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
          .join(" · "),
      ),
    );
    b.append(
      project(c.engine, "consumers"),
      name,
      el("code", null, c.kafka ? c.kafka.lag : id || "—"),
    );
    b.title = [
      c.consumer,
      c.engine,
      c.instance,
      c.reference,
      c.kafka ? groupPosition(c.kafka, standalone) : id,
    ]
      .filter(Boolean)
      .join(" · ");
    b.onclick = () => focusClient(key);
    consumers.append(b);
  }
  if (!graphClients.length)
    consumers.append(el("p", null, "No consumer positions"));
  const top = panel.scrollTop;
  for (const [index, box] of sections.entries()) {
    const current = panel.children[index];
    if (!current) panel.append(box);
    else if (current !== box) current.replaceWith(box);
  }
  while (panel.children.length > sections.length)
    panel.lastElementChild.remove();
  panel.scrollTop = top;
}
