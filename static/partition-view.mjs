import { rangeProgress, pageSize } from "./queue-layout.mjs";
import { el, svg, icon } from "./lineage-view.mjs";

const colors = [
  "var(--aqua)",
  "var(--violet)",
  "var(--gold)",
  "var(--accent)",
  "light-dark(#8a485b,#e7a7b7)",
  "light-dark(#43628b,#a6c2ea)",
  "light-dark(#73532c,#e6cc8a)",
];
const color = (i) => colors[i % colors.length];
const shortOffset = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumSignificantDigits: 3,
});
function number(value, narrow) {
  if (value == null) return "—";
  if (narrow && value.length <= 5) return value;
  const n = BigInt(value);
  if (!narrow && value.length <= 7) return n.toLocaleString("en-US");
  return n >= 1000000000000000n
    ? n.toLocaleString("en-US", {
        notation: "scientific",
        maximumFractionDigits: 0,
      })
    : shortOffset.format(n);
}
function text(node, value) {
  if (node.textContent !== value) node.textContent = value;
}
function handle(id, cls) {
  const b = el("button", "graph-handle " + cls);
  b.dataset.id = id;
  return b;
}
function control(cls, label, select) {
  const b = el("button", "queue-control " + cls, label);
  b.onclick = select;
  return b;
}
// A pair of paths per range keeps the overview independent of the group count.
function rangeStrip(queue, choose) {
  const strip = el("div", "queue-ranges");
  strip.style.height = queue.rangeHeight + "px";
  strip.setAttribute("role", "group");
  strip.setAttribute("aria-label", "Partition ranges");
  function step(id, label, arrow) {
    const b = control("", arrow, () => choose(id, true));
    b.disabled = id == null;
    b.setAttribute("aria-label", label);
    strip.append(b);
  }
  const paged = queue.previous != null || queue.next != null;
  if (paged) step(queue.previous, "Previous ranges", "‹");
  const grid = el("div", "range-grid");
  const ranges = queue.ranges.map(({ first, last, current }) => {
    const b = control(
      "queue-range",
      first === last ? "P" + first : "P" + first + "–" + last,
      () => choose(first, true),
    );
    b.setAttribute("aria-pressed", String(current));
    const bars = svg("svg", {
      "aria-hidden": true,
      viewBox: "0 0 " + pageSize * 4 + " 16",
      preserveAspectRatio: "none",
    });
    const background = svg("path", { stroke: "var(--rule)" });
    const progress = svg("path", { stroke: "currentColor" });
    bars.append(background, progress);
    b.prepend(bars);
    grid.append(b);
    return { b, progress, background };
  });
  strip.append(grid);
  if (paged) step(queue.next, "Next ranges", "›");
  function update(queue, client) {
    const values = rangeProgress(queue, client);
    const index = queue.groups.findIndex((g) => g.key === client);
    const name =
      index < 0 ? "Least advanced commit" : queue.groups[index].client.consumer;
    ranges.forEach(({ b, progress, background }, i) => {
      let rails = "",
        marks = "";
      values.slice(i * pageSize, (i + 1) * pageSize).forEach((ratio, j) => {
        const x = 4 * j + 2;
        rails += "M" + x + " 0v16";
        if (ratio != null)
          marks += "M" + x + " 0v" + (1 + Math.round(ratio * 15));
      });
      b.title = name + " · start to log end · blank if unavailable";
      progress.style.color = index < 0 ? "var(--accent)" : color(index);
      progress.setAttribute("d", marks);
      background.setAttribute("d", rails);
    });
  }
  return { strip, update };
}

function column(partition, queue, choose, focus) {
  const { groups, compact } = queue;
  const column = el("div", "partition-queue");
  const header = control("partition-index", "P" + partition, () =>
    choose(partition),
  );
  header.title = "Inspect partition " + partition;
  const start = el("span"),
    end = el("span");
  const rail = control("offset-rail", "", () => choose(partition));
  rail.setAttribute("aria-label", header.title);
  const track = el("div", "queue-track");
  track.append(rail);
  const marks = groups.map(({ key }, i) => {
    const b = control("queue-marker", "", () => focus(key, partition));
    b.style.setProperty("--group", color(i));
    b.style.left = ((i + 0.5) * 100) / groups.length + "%";
    b.dataset.group = key;
    b.style.setProperty("--lane", 100 / groups.length + "%");
    track.append(b);
    return b;
  });
  const value = el("span", "focus-value");
  column.append(header, start, track, end);
  const labels = compact
    ? []
    : groups.map(({ key }, i) => {
        const label = control("queue-commit", "", () => focus(key, partition));
        label.style.setProperty("--group", color(i));
        column.append(label);
        return label;
      });
  if (compact) column.append(value);
  return { column, header, start, end, marks, value, rail, labels };
}

function updateColumn(view, part, queue, tracks, client) {
  const active = queue.focus === part.partition;
  view.column.classList.toggle("chosen", active);
  view.header.setAttribute("aria-pressed", String(active));
  const narrow = queue.pitch < 70;
  text(view.start, number(part.earliest, narrow));
  view.start.title = "Log start · " + (part.earliest ?? "Unknown");
  text(view.end, number(part.end, narrow));
  view.end.title = "Log end (exclusive) · " + (part.end ?? "Unknown");
  let label = "";
  let progress = null;
  queue.groups.forEach(({ key, client: c }, i) => {
    const { fraction, label: status, committed } = tracks[i];
    if (fraction != null && (!client || key === client))
      progress = Math.min(progress ?? 1, fraction);
    const mark = view.marks[i];
    const title = [
      c.consumer,
      "P" + part.partition,
      committed == null ? "No commit" : "Committed next " + committed,
      status,
    ].join(" · ");
    mark.title = title;
    mark.setAttribute("aria-label", title);
    mark.setAttribute("aria-pressed", String(key === client && active));
    mark.classList.toggle("unplaced", fraction == null);
    mark.classList.toggle("muted-track", !!client && key !== client);
    mark.style.top = fraction == null ? "" : fraction * 100 + "%";
    if (!queue.compact) {
      const b = view.labels[i];
      text(b, number(committed, narrow));
      b.setAttribute("aria-label", title);
      b.title = title;
      b.classList.toggle("muted-track", !!client && key !== client);
      b.setAttribute("aria-pressed", String(key === client && active));
    }
    if (queue.compact && client === key) {
      label = number(committed, narrow);
      view.value.title = title;
      view.value.style.color = color(i);
    }
  });
  view.rail.style.setProperty("--progress", (progress ?? 0) * 100 + "%");
  text(view.value, label);
}

// Only rebuild cards when the visible partitions or group membership changes.
// Live polls patch the existing buttons so focus, drags and transitions survive.
export class PartitionView {
  constructor(nodes, links, choose, focus) {
    Object.assign(this, { nodes, links, choose, focus });
  }
  clear() {
    this.signature = null;
    this.columns = this.cards = this.frame = this.overview = null;
  }
  render(graph, client) {
    const { data, latest, queue } = graph;
    const { page, groups, ranges, compact, pitch } = queue;
    const signature = JSON.stringify([
      latest,
      queue.offScale,
      compact,
      page.map((p) => p.partition),
      groups.map((g) => g.key),
      ranges,
      queue.previous,
      queue.next,
    ]);
    if (this.signature !== signature) {
      this.signature = signature;
      this.frame = el("div", "partition-topic");
      const title = handle(latest, "partition-title");
      title.append(
        icon("datasets"),
        el("strong", null, data.topic),
        el("span", null, data.cluster),
      );
      title.title = data.cluster + " / " + data.topic;
      this.frame.append(title);
      this.overview = ranges.length ? rangeStrip(queue, this.choose) : null;
      if (this.overview) this.frame.append(this.overview.strip);
      const body = el("div", "queue-body" + (compact ? " compact" : ""));
      body.style.setProperty("--pitch", pitch + "px");
      body.classList.toggle("narrow", pitch < 70);
      body.classList.toggle("paired", !compact && groups.length === 2);
      const axis = el("div", "queue-axis");
      for (const name of [
        "Partition",
        "Start",
        "Offsets ↓",
        "End",
        compact ? "Commit" : groups.length ? "Commit" : "",
        ...(!compact && groups.length === 2 ? [""] : []),
        ...(queue.offScale ? ["Off scale"] : []),
      ])
        axis.append(el("span", null, name));
      body.append(axis);
      this.columns = page.map((p) =>
        column(p.partition, queue, this.choose, this.focus),
      );
      body.append(...this.columns.map((v) => v.column));
      this.frame.append(body);
      this.cards = groups.map(({ key, client: c }, i) => {
        const button = handle(key, "partition-group");
        button.style.setProperty("--group", color(i));
        const name = el("strong");
        name.append(icon("consumers"), el("span", null, c.consumer));
        const lag = el("small");
        button.append(name, lag);
        const path = svg("path", {
          stroke: color(i),
          fill: "none",
          "stroke-width": 1.6,
        });
        button.onmouseenter = button.onfocus = () =>
          path.classList.add("trace");
        button.onmouseleave = button.onblur = () =>
          path.classList.remove("trace");
        return { button, lag, path };
      });
      this.nodes.replaceChildren(
        this.frame,
        ...this.cards.map((v) => v.button),
      );
      this.links.replaceChildren(...this.cards.map((v) => v.path));
    }
    this.overview?.update(queue, client);
    this.columns.forEach((view, i) =>
      updateColumn(view, page[i], queue, queue.tracks[i], client),
    );
    this.cards.forEach(({ button, lag, path }, i) => {
      const g = groups[i];
      text(lag, g.client.kafka.lag);
      button.title = g.client.consumer + " · " + g.client.kafka.lag;
      button.setAttribute("aria-pressed", String(client === g.key));
      path.setAttribute(
        "opacity",
        client === g.key ? ".9" : client || compact ? ".09" : ".42",
      );
    });
  }
  draw({ positions, latest, queue }) {
    const origin = positions.get(latest);
    const bounds = {
      left: Infinity,
      top: Infinity,
      right: -Infinity,
      bottom: -Infinity,
    };
    function place(element, { x, y, w, h }) {
      element.style.transform = "translate(" + x + "px," + y + "px)";
      element.style.width = w + "px";
      element.style.height = h + "px";
      bounds.left = Math.min(bounds.left, x);
      bounds.top = Math.min(bounds.top, y);
      bounds.right = Math.max(bounds.right, x + w);
      bounds.bottom = Math.max(bounds.bottom, y + h);
    }
    place(this.frame, origin);
    this.cards.forEach(({ button, path }, i) => {
      const p = positions.get(queue.groups[i].key);
      place(button, p);
      const above = p.y + p.h / 2 < origin.y + origin.h / 2;
      const sy = origin.y + (above ? 0 : origin.h),
        ty = p.y + (above ? p.h : 0);
      const tx = p.x + p.w / 2,
        bend = (ty - sy) * 0.52;
      const lines = queue.page.map((_, j) => {
        const sx =
          origin.x +
          origin.w / 2 +
          32 +
          (j - (queue.page.length - 1) / 2) * queue.pitch +
          ((i - (queue.groups.length - 1) / 2) * (queue.pitch - 5)) /
            queue.groups.length;
        return (
          "M" +
          sx +
          " " +
          sy +
          " C" +
          sx +
          " " +
          (sy + bend) +
          " " +
          tx +
          " " +
          (ty - bend) +
          " " +
          tx +
          " " +
          ty
        );
      });
      path.setAttribute("d", lines.join(" "));
    });
    return bounds;
  }
}
