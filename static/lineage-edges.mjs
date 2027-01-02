import { el, svg } from "./lineage-view.mjs";
import { offsetBracket, topicSummary } from "./lineage-layout.mjs";

export function drawEdges(
  linkLayer,
  layer,
  { data, positions, byId, clients, W, H, laneColor, markerSpace },
) {
  const linked = !!data.table_topics?.length;

  const links = document.createDocumentFragment();
  // Poll coordinates stay fixed when the window advances. Reuse the paths
  // that still have the same endpoints, even when the user drags a card.
  const paths =
    data.format === "Kafka"
      ? new Map(
          Array.from(linkLayer.children, (node) => [node.dataset.child, node]),
        )
      : null;
  function path(d, color, dashed = false) {
    links.append(
      svg("path", {
        d,
        fill: "none",
        stroke: color,
        "stroke-width": 2.5,
        "stroke-dasharray": dashed ? "4 5" : "none",
      }),
    );
  }
  let left = Infinity,
    top = Infinity,
    right = -Infinity,
    bottom = -Infinity;
  for (const [id, p] of positions) {
    const node = byId.get(id),
      parent = positions.get(node.parent),
      color = laneColor(p.lane);
    p.element.style.transform = "translate(" + p.x + "px," + p.y + "px)";
    left = Math.min(left, p.x - 16);
    right = Math.max(right, p.x + W + 16);
    top = Math.min(top, p.y - 46);
    bottom = Math.max(bottom, p.y + H + 12 + p.badges * 32);
    if (node.materialization) {
      const batch = node.materialization;
      const target = positions.get(batch.snapshot);
      if (target && batch.partitions.length) {
        const { bracket, leader, caption } = offsetBracket(p, target, W, H);
        if (caption) {
          const label = svg("text", {
            ...caption,
            "text-anchor": "middle",
            fill: "var(--offset-range)",
            "font-size": 11,
          });
          label.textContent = batch.historical
            ? "Historical"
            : "First added in";
          links.append(label);
        }
        path(bracket, "var(--offset-range)", batch.historical);
        path(leader, "var(--offset-range)", batch.historical);
      }
      const prev = positions.get(p.prior);
      if (
        prev &&
        batch.retention !== "Before log start" &&
        byId.get(p.prior).materialization.retention !== "Before log start"
      ) {
        const sx = prev.x + W / 2,
          sy = prev.y + H + markerSpace(prev),
          tx = p.x + W / 2,
          ty = p.y,
          mid = (sy + ty) / 2;
        path(
          `M${sx} ${sy} C${sx} ${mid} ${tx} ${mid} ${tx} ${ty}`,
          "var(--offset-range)",
          p.pending,
        );
      }
      continue;
    }
    if (linked) {
      const tx = p.x + W / 2,
        ty =
          p.y -
          (p.element.querySelector(".node-flags")?.children.length ? 18 : 0);
      if (parent) {
        const sx = parent.x + W / 2,
          sy = parent.y + H + markerSpace(parent);
        const mid = (sy + ty) / 2;
        path(
          `M${sx} ${sy} C${sx} ${mid} ${tx} ${mid} ${tx} ${ty}`,
          color,
          node.expired || byId.get(node.parent)?.expired,
        );
        path(`M${tx - 4} ${ty - 9} l4 6 4 -6`, color);
      } else if (node.parent) path(`M${tx} ${ty - 24} v21`, color, true);
      continue;
    }
    const endX = p.x,
      endY = p.y + H / 2;
    if (parent) {
      const sx = parent.x + W,
        sy = parent.y + H / 2;
      const mid = (sx + endX) / 2;
      let curve;
      if (endX > sx) {
        curve =
          "M" +
          sx +
          " " +
          sy +
          " C" +
          mid +
          " " +
          sy +
          " " +
          mid +
          " " +
          endY +
          " " +
          endX +
          " " +
          endY;
      } else {
        const via = Math.min(p.y, parent.y) - 53;
        curve =
          "M" +
          sx +
          " " +
          sy +
          " q24 0 24 -20 V" +
          via +
          " H" +
          (endX - 24) +
          " V" +
          (endY - 20) +
          " q0 20 24 20";
      }
      const arrow = "M" + (endX - 9) + " " + (endY - 4) + " l6 4 -6 4";
      const d = curve + " " + arrow;
      if (paths?.get(id)?.getAttribute("d") === d) paths.delete(id);
      else {
        path(d, color);
        if (paths) links.lastChild.dataset.child = id;
      }
    } else if (node.parent)
      path("M" + (endX - 30) + " " + endY + " h28", color, true);
  }
  if (paths) {
    for (const line of paths.values()) line.remove();
    linkLayer.append(links);
  } else linkLayer.replaceChildren(links);
  for (const { id, button, offset } of clients.values()) {
    const p = positions.get(id);
    const mx = p.x - (p.kafka ? 22 : data.format === "Kafka" ? 20 : 9),
      my = p.y + H + 9 + offset * 31;
    button.style.transform = `translate(${mx}px,${my}px)`;
    right = Math.max(right, mx + 174 + 16);
    bottom = Math.max(bottom, my + 28 + 16);
  }
  const bounds = positions.size ? { left, top, right, bottom } : null;
  layer.replaceChildren();
  if (!linked || !bounds) return bounds;
  return drawEnvelopes(layer, bounds, positions, data, W, H, markerSpace);
}

function drawEnvelopes(layer, bounds, positions, data, W, H, markerSpace) {
  const points = [...positions.values()];
  const lanes = new Map();
  for (const p of points) if (!p.kafka) lanes.set(p.lane, p.homeX);
  const frame = {
    left: Math.min(...points.map((p) => p.x), ...lanes.values()) - 36,
    right: Math.max(...points.map((p) => p.x), ...lanes.values()) + W + 36,
    top: Math.min(...points.map((p) => p.y)) - 109,
    bottom: Math.max(...points.map((p) => p.y + H + markerSpace(p))) + 60,
  };
  frame.left = Math.min(
    frame.left,
    ...Array.from(lanes.values(), (x) => x - 250 - 36),
  );
  const topics = data.table_topics;
  const element = el("div", "table-topic-envelope graph-envelope");
  Object.assign(element.style, {
    left: frame.left + "px",
    top: frame.top + "px",
    width: frame.right - frame.left + "px",
    height: frame.bottom - frame.top + "px",
  });
  const header = el("div", "envelope-header");
  header.append(
    el("strong", null, topics.map((t) => t.topic).join(", ")),
    el("small", null, "AutoMQ Table Topic"),
  );
  element.append(header);
  for (const [lane, x] of lanes) {
    const hasKafka =
      lane === 0 || points.some((p) => p.kafka && p.lane === lane);
    for (const kafka of hasKafka ? [true, false] : [false]) {
      const strip = el(
        "div",
        "topic-lane " + (kafka ? "log-lane" : "iceberg-lane"),
      );
      strip.style.left = x - (kafka ? 250 : 0) + W / 2 - frame.left + "px";
      strip.append(
        el("strong", null, kafka ? "Kafka log" : "Iceberg"),
        el("small", null, kafka ? "S3Stream · offsets" : "Parquet · snapshots"),
      );
      element.append(strip);
    }
  }
  const footer = el("div", "topic-boundaries");
  for (const topic of topics) {
    const row = el("div");
    if (topics.length > 1) row.append(el("strong", null, topic.topic));
    else if (topic.boundaries.length === 1) {
      const b = topic.boundaries[0];
      row.append(
        el(
          "span",
          null,
          "P" + b.partition + " · Log start " + (b.earliest ?? "unknown"),
        ),
        el("span", null, "Log end " + (b.head ?? "unknown")),
      );
    } else
      row.append(
        el(
          "span",
          null,
          topic.boundaries.length
            ? topic.boundaries.length + " partitions"
            : "Partitions unknown",
        ),
      );
    row.append(el("strong", null, topicSummary(topic)));
    footer.append(row);
  }
  element.append(footer);
  const extra = 26 * (topics.length - 1);
  frame.bottom += extra;
  element.style.height = frame.bottom - frame.top + "px";
  layer.append(element);
  return {
    left: Math.min(bounds.left, frame.left - 12),
    right: Math.max(bounds.right, frame.right + 12),
    top: Math.min(bounds.top, frame.top - 10),
    bottom: Math.max(bounds.bottom, frame.bottom + 12),
  };
}
