import {
  el,
  icon,
  project,
  fmt,
  clientKey,
  cursorLabel,
} from "./lineage-view.mjs";
import { readerPosition as position } from "./lineage-layout.mjs";

export function renderNodes(
  nodeLayer,
  markerLayer,
  {
    data,
    positions,
    old,
    byId,
    clients,
    graphClients,
    selection,
    latest,
    laneColor,
    focusClient,
  },
) {
  const standalone = data.format === "Kafka";
  const nodes = document.createDocumentFragment();
  if (standalone) {
    for (const [id, prior] of old) {
      if (!positions.has(id)) prior.element.remove();
    }
  }
  const pointers = new Map();
  for (const ref of data.references) {
    if (!pointers.has(ref.head)) pointers.set(ref.head, []);
    pointers.get(ref.head).push(ref);
  }
  for (const [id, p] of positions) {
    const n = byId.get(id);
    // Poll bodies are immutable. Reuse unchanged cards as the window slides.
    const prior = standalone && old.get(id);
    const head = id === latest ? (data.stale ? "Stale" : "Log end") : "";
    if (prior && prior.headLabel === head && prior.parts === n.partitions) {
      p.element = prior.element;
      p.headLabel = head;
      p.parts = n.partitions;
      continue;
    }
    const button = el("button", "node");
    button.dataset.id = id;
    if (n.materialization) {
      const batch = n.materialization;
      button.classList.add("offset-batch");
      button.classList.toggle("pending-batch", !!batch.pending);
      button.classList.toggle(
        "past-start",
        batch.retention === "Before log start",
      );
      button.classList.toggle("historical", batch.historical);
      button.style.setProperty(
        "--lane",
        batch.pending ? "var(--buffer)" : "var(--offset-range)",
      );
      button.title = [
        batch.cluster + " / " + batch.topic,
        batch.retention,
        batch.pending
          ? "Awaiting Iceberg materialization"
          : "First written in snapshot " +
            batch.snapshot +
            (batch.historical ? " · expired" : ""),
        ...batch.partitions.map(
          (part) => `P${part.partition} ${part.start} → ${part.end}`,
        ),
      ].join(" · ");
      button.setAttribute("aria-pressed", String(id === selection));
      const label = el("span", "node-id");
      label.append(
        el(
          "strong",
          null,
          batch.pending ? "Awaiting Iceberg" : batch.retention,
        ),
      );
      button.append(label);
      if (batch.partitions.length) {
        const ranges = el("span", "batch-ranges");
        for (const part of batch.partitions.slice(0, 2))
          ranges.append(
            el("code", null, `P${part.partition} ${part.start} → ${part.end}`),
          );
        if (batch.partitions.length > 2)
          ranges.append(
            el("small", null, `+${batch.partitions.length - 2} partitions`),
          );
        button.append(ranges);
      } else button.append(el("small", null, "Range unavailable"));
      p.element = button;
      nodes.append(button);
      continue;
    }
    if (standalone) {
      p.headLabel = head;
      p.parts = n.partitions;
      button.classList.add("broker-sample");
      button.style.setProperty("--lane", laneColor(p.lane));
      button.setAttribute("aria-pressed", String(id === selection));
      button.title = [
        data.topic + " · " + fmt(n.timestamp_ms) + " UTC",
        ...n.partitions
          .slice(0, 8)
          .map(
            (part) => "P" + part.partition + " end " + (part.end ?? "unknown"),
          ),
      ].join(" · ");
      if (n.partitions.length > 8)
        button.title += " · Select to see all partitions";
      const flags = el("span", "node-flags");
      if (id === latest)
        flags.append(
          el("span", "pointer branch", data.stale ? "Stale" : "Log end"),
        );
      const title = el("span", "node-id");
      title.append(
        icon("branch"),
        el("code", null, fmt(n.timestamp_ms) + " UTC"),
      );
      const line = el("span", "node-caption");
      line.append(
        el(
          "span",
          null,
          n.partitions.length === 1
            ? "P" +
                n.partitions[0].partition +
                " @ " +
                (n.partitions[0].end ?? "unknown")
            : n.partitions.length + " partitions",
        ),
      );
      button.append(flags, title, line);
      p.element = button;
      if (prior) prior.element.replaceWith(button);
      else nodes.append(button);
      continue;
    }
    if (n.expired) button.classList.add("expired");
    if (n.operation === "replace") button.classList.add("rewrite");
    button.style.setProperty("--lane", laneColor(p.lane));
    button.title =
      n.kind + " " + id + " · " + fmt(n.timestamp_ms) + " UTC · " + n.size;
    button.setAttribute("aria-pressed", String(id === selection));
    const flags = el("span", "node-flags");
    const refs = pointers.get(id) || [];
    function flag(type, label) {
      const badge = el("span", "pointer " + type);
      badge.append(
        icon(type === "tag" ? "tag" : "branch"),
        el("span", null, label),
      );
      flags.append(badge);
    }
    if (n.children > 1) flag("fork", "Fork");
    if (refs.length)
      flag(
        refs[0].kind,
        refs[0].name + (refs.length > 1 ? " +" + (refs.length - 1) : ""),
      );
    const label = el("span", "node-id");
    if (data.format.toLowerCase() === "hudi") label.classList.add("instant");
    else label.append(icon("datasets"));
    label.append(el("code", null, id));
    const meta = el("span", "node-caption");
    meta.append(
      el(
        "span",
        null,
        n.expired
          ? "Expired"
          : n.operation === "replace"
            ? "Rewrite"
            : (n.committed ? "" : "Seen ") + fmt(n.timestamp_ms),
      ),
      el("span", null, n.size),
    );
    button.append(flags, label, meta);
    p.element = button;
    nodes.append(button);
  }
  // Standalone history is rendered newest first. Insert only new cards,
  // including late backfills, without detaching all unchanged SVG icons.
  if (standalone) {
    let next = null;
    for (const n of data.revisions.toReversed()) {
      const card = positions.get(n.id).element;
      if (card.parentNode !== nodeLayer) nodeLayer.insertBefore(card, next);
      next = card;
    }
  } else nodeLayer.replaceChildren(nodes);
  const present = new Set();
  const counts = new Map();
  for (const c of graphClients) {
    const groupKey = clientKey(c);
    const anchors = c.kafka
      ? c.kafka.anchors.filter((anchor) => positions.has(anchor.id))
      : [{ id: position(c) }];
    const primary =
      anchors.find((anchor) => anchor.id === position(c)) || anchors[0];
    for (const anchor of anchors) {
      const id = anchor.id,
        key = anchor === primary ? groupKey : JSON.stringify([groupKey, id]),
        p = positions.get(id);
      if (!p) continue;
      present.add(key);
      let marker = clients.get(key);
      if (!marker) {
        const button = el("button", "marker");
        button.append(el("b", null, c.consumer));
        const offsetLabel = c.kafka ? el("span", "cursor-offset") : null;
        if (offsetLabel) button.append(offsetLabel);
        marker = { button, offsetLabel };
        clients.set(key, marker);
        markerLayer.append(button);
      }
      marker.button.onclick = () =>
        focusClient(groupKey, c.kafka && id !== position(c) ? id : "");
      marker.groupKey = groupKey;
      marker.button.classList.toggle("kafka-group", !!c.kafka);
      if (marker.offsetLabel) {
        marker.offsetLabel.textContent = standalone
          ? c.kafka.lag
          : anchor.cursors.length === 1
            ? cursorLabel(anchor)
            : anchor.cursors.length + " partitions";
      }
      if (marker.engine !== c.engine) {
        marker.button.querySelector("img, svg")?.remove();
        marker.button.prepend(project(c.engine, "consumers"));
        marker.engine = c.engine;
      }
      marker.id = id;
      marker.offset = counts.get(id) || 0;
      counts.set(id, marker.offset + 1);
      marker.button.classList.toggle("stacked", marker.offset > 0);
      marker.button.title = c.kafka
        ? [
            c.consumer,
            "Kafka",
            c.kafka.topic,
            standalone && anchor.cursors.length > 3
              ? anchor.cursors.length + " partitions"
              : "Committed next " + cursorLabel(anchor),
            c.kafka.lag,
          ].join(" · ")
        : [c.consumer, c.engine, c.instance].filter(Boolean).join(" · ") +
          " · " +
          (c.current ? "Processing " : "Processed ") +
          id;
      marker.button.setAttribute("aria-label", marker.button.title);
    }
  }
  for (const [key, marker] of clients) {
    if (!present.has(key)) {
      marker.button.remove();
      clients.delete(key);
    }
  }
}
