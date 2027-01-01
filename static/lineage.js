import {
  datasetIndex,
  layoutGraph,
  topicGraph,
  kafkaGraphContent,
  placeKafkaBatches,
  offsetBracket,
  topicSummary,
  readerPosition as position,
} from "./lineage-layout.mjs";

// The graph is a local view of reported pointers. Edits never send ingestion events.
const $ = (selector) => document.querySelector(selector);
const board = $("#canvas");
if (board) start();

function start() {
  const picker = $("#dataset"),
    chooser = $("#consumer-picker"),
    search = $("#consumer-search"),
    list = $("#consumer-options"),
    windowSize = $("#window-size"),
    world = $("#world"),
    mini = $("#minimap"),
    ctx = mini.getContext("2d");
  const stream = $("#stream"),
    panel = $("#inspector"),
    message = $(".graph-message");
  const W = 156,
    H = 76,
    DX = 200,
    DY = 190;
  const url = new URL(location.href);
  const partition = $("#partition");
  const cluster = () => picker.selectedOptions[0]?.dataset.cluster;
  const topic = () => data?.format === "Kafka";
  function choose(name, reference) {
    const index = datasetIndex(picker.options, name, reference);
    if (index < 0) return false;
    picker.selectedIndex = index;
    return true;
  }
  if (
    choose(url.searchParams.get("dataset"), url.searchParams.get("cluster"))
  ) {
    if (performance.getEntriesByType("navigation")[0]?.type === "navigate")
      window.recordDatasetView(picker.value);
  } else if (url.searchParams.has("dataset")) {
    // A retired or ambiguous cluster must never open the first option.
    const unavailable = new Option("Dataset unavailable · select a dataset", "");
    unavailable.disabled = true;
    picker.add(unavailable, 0);
    picker.selectedIndex = 0;
  }
  if (
    [...windowSize.options].some(
      (o) => o.value === url.searchParams.get("limit"),
    )
  )
    windowSize.value = url.searchParams.get("limit");
  const offsets = new Map(),
    clients = new Map();
  let data,
    positions = new Map(),
    byId = new Map(),
    selection = "",
    follow = true,
    live = false,
    drag = null;
  let scale = 1,
    x = 0,
    y = 0,
    mapTransform,
    bounds,
    soon,
    request,
    revisionKey,
    requestedRef = url.searchParams.get("ref");
  let graphClients = [],
    selectedAnchor = "",
    selectedClient = "",
    latest = "",
    anchor = "";
  const linked = () => !!data?.table_topics?.length;
  const prefersReduced = matchMedia("(prefers-reduced-motion: reduce)");
  const el = (tag, cls, text) => {
    const element = document.createElement(tag);
    if (cls) element.className = cls;
    if (text !== undefined) element.textContent = text;
    return element;
  };
  const ns = "http://www.w3.org/2000/svg";
  function svg(tag, attrs) {
    const node = document.createElementNS(ns, tag);
    for (const [key, value] of Object.entries(attrs))
      node.setAttribute(key, value);
    return node;
  }
  function icon(name) {
    const i = svg("svg", {
      class: "icon",
      "aria-hidden": true,
      viewBox: "0 0 24 24",
    });
    if (name === "tag")
      i.append(svg("path", { d: "M3 3h9l10 10-9 9L3 12ZM8 8h.01" }));
    else i.append(svg("use", { href: "#i-" + name }));
    return i;
  }
  const marks = new Map([
    ["flink", "flink.png"],
    ["spark", "spark.ico"],
    ["iceberg", "iceberg.png"],
    ["hudi", "hudi.ico"],
  ]);
  function project(name, fallback) {
    const file = marks.get(name?.toLowerCase());
    if (!file) return icon(fallback);
    const img = el("img", "project-mark");
    img.src = "./marks/" + file;
    img.alt = name;
    return img;
  }
  const fmt = (t) => new Date(t).toISOString().slice(11, 19);
  const clientKey = (c) =>
    c.kafka
      ? JSON.stringify(["kafka", c.reference, c.kafka.topic_id, c.consumer])
      : JSON.stringify([c.reference, c.consumer, c.instance]);
  const focusedPosition = (c) =>
    c.kafka?.anchors.some((anchor) => anchor.id === selectedAnchor)
      ? selectedAnchor
      : position(c);
  const laneColor = (lane) =>
    ["var(--blue)", "var(--violet)", "var(--aqua)", "var(--gold)"][lane % 4];
  const clamp = (v, a, b) => Math.max(a, Math.min(v, b));
  function status(error) {
    const label = $("#as-of");
    label.classList.toggle("is-live", live && !error);
    label.textContent =
      error || (live ? "Live" : "Static") + " · " + fmt(data.as_of_ms) + " UTC";
  }

  function layout(previous, content) {
    const result = layoutGraph(data, previous, offsets, DX, DY, content);
    latest = result.latest;
    placeKafkaBatches(result.positions, content, offsets, H, latest);
    for (const id of offsets.keys())
      if (!result.positions.has(id)) offsets.delete(id);
    return result.positions;
  }

  const cursorLabel = (anchor) =>
    anchor.cursors
      .map((p) => "P" + p.partition + " @ " + p.committed)
      .join(", ");
  const groupPosition = (group) =>
    group.stale
      ? "Stale offset sample"
      : group.anchors.length
        ? group.anchors.map(cursorLabel).join(", ")
        : topic()
          ? group.position
          : "No matching range";
  const markerSpace = (p) => (p.badges ? 9 + p.badges * 31 : 0);
  function build() {
    const old = positions;
    const previousSelection = selection;
    const content = kafkaGraphContent(data);
    graphClients = [...data.consumers, ...content.clients];
    byId = new Map(
      [...data.revisions, ...content.batches].map((n) => [n.id, n]),
    );
    positions = layout(old, content);
    $("#kafka-graph-key").hidden = !linked();
    $("#kafka-group-key").hidden = !linked() && !topic();
    $("#topic-key").hidden = !topic();
    $("#partition-filter").hidden = !topic();
    board.classList.toggle("standalone-topic", topic());
    if (topic() && url.searchParams.get("partition") && !partition.value)
      updateUrl();
    board.classList.toggle("linked-topic", linked());
    if (selectedClient) {
      const c = graphClients.find((r) => clientKey(r) === selectedClient);
      if (!c) selectedClient = "";
      selection =
        c && positions.has(focusedPosition(c)) ? focusedPosition(c) : "";
    }
    if (
      (!selectedClient && !positions.has(selection)) ||
      (selection === anchor && follow && !selectedClient)
    )
      selection = latest;
    anchor = latest;
    const nodes = document.createDocumentFragment();
    const pointers = new Map();
    for (const ref of data.references) {
      if (!pointers.has(ref.head)) pointers.set(ref.head, []);
      pointers.get(ref.head).push(ref);
    }
    for (const [id, p] of positions) {
      const n = byId.get(id);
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
              el(
                "code",
                null,
                `P${part.partition} ${part.start} → ${part.end}`,
              ),
            );
          if (batch.partitions.length > 2)
            ranges.append(
              el("small", null, `+${batch.partitions.length - 2} partitions`),
            );
          button.append(ranges);
        } else button.append(el("small", null, "Range unavailable"));
        button.onclick = (e) => {
          if (e.detail === 0) select(id, false);
        };
        p.element = button;
        nodes.append(button);
        continue;
      }
      if (topic()) {
        button.classList.add("broker-sample");
        button.style.setProperty("--lane", laneColor(p.lane));
        button.setAttribute("aria-pressed", String(id === selection));
        button.title = [
          data.topic + " · " + fmt(n.timestamp_ms) + " UTC",
          ...n.partitions.map(
            (part) => "P" + part.partition + " end " + (part.end ?? "unknown"),
          ),
        ].join(" · ");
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
        button.onclick = (e) => {
          if (e.detail === 0) select(id, false);
        };
        p.element = button;
        nodes.append(button);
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
      button.onclick = (e) => {
        if (e.detail === 0) select(id, false);
      };
      p.element = button;
      nodes.append(button);
    }
    $("#nodes").replaceChildren(nodes);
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
          $("#markers").append(button);
        }
        marker.button.onclick = () =>
          focusClient(groupKey, c.kafka && id !== position(c) ? id : "");
        marker.groupKey = groupKey;
        marker.button.classList.toggle("kafka-group", !!c.kafka);
        if (marker.offsetLabel) {
          marker.offsetLabel.textContent = topic()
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
              "Committed next " + cursorLabel(anchor),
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
    message.hidden = !!positions.size;
    message.textContent = topic()
      ? "No partition samples yet"
      : "No revision metadata yet";
    const hudi = data.format.toLowerCase() === "hudi";
    const buffered = content.batches.filter(
      (batch) => batch.materialization.pending,
    ).length;
    const materialized = content.batches.length - buffered;
    $("#window-count").replaceChildren(
      project(data.format, "datasets"),
      (data.format || "Unspecified format") +
        " · " +
        data.revisions.length +
        " of " +
        data.total +
        (topic()
          ? " log end samples"
          : hudi
            ? " completion instants"
            : data.format === "Delta Lake"
              ? " commit versions"
              : " revisions") +
        (linked()
          ? ` · ${materialized} Kafka ${materialized === 1 ? "batch" : "batches"}`
          : "") +
        (buffered
          ? ` · ${buffered} pending ${buffered === 1 ? "range" : "ranges"}`
          : ""),
    );
    redraw();
    if (requestedRef) {
      const ref = data.references.find((r) => r.name === requestedRef);
      requestedRef = null;
      if (ref && positions.has(ref.head)) {
        selection = ref.head;
        follow = selection === latest;
        if (!follow) center(selection);
      }
    }
    inspect();
    if (
      selectedClient &&
      selection &&
      previousSelection !== selection &&
      live
    ) {
      // Allow a hop to finish before recentering on a tracked consumer.
      const p = positions.get(selection),
        left = x + p.x * scale,
        top = y + p.y * scale;
      if (
        left < 12 ||
        left + W * scale > board.clientWidth - 12 ||
        top < 30 ||
        top + (H + (topic() ? markerSpace(p) : 40)) * scale >
          board.clientHeight - 50
      ) {
        clearTimeout(soon);
        const tracked = selectedClient;
        soon = setTimeout(
          () => {
            if (tracked === selectedClient && live) center(selection);
          },
          prefersReduced.matches ? 0 : 520,
        );
      }
    }
    if (follow) {
      clearTimeout(soon);
      if (
        old.size &&
        old.has(latest) === false &&
        live &&
        !prefersReduced.matches
      )
        soon = setTimeout(() => {
          if (follow) recent(true);
        }, 340);
      else recent(false);
    }
  }

  function redraw() {
    const links = document.createDocumentFragment();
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
      if (linked()) {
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
        path(curve, color);
        path("M" + (endX - 9) + " " + (endY - 4) + " l6 4 -6 4", color);
      } else if (node.parent)
        path("M" + (endX - 30) + " " + endY + " h28", color, true);
    }
    $("#links").replaceChildren(links);
    for (const { id, button, offset } of clients.values()) {
      const p = positions.get(id);
      const mx = p.x - (p.kafka ? 22 : topic() ? 20 : 9),
        my = p.y + H + 9 + offset * 31;
      button.style.transform = `translate(${mx}px,${my}px)`;
      right = Math.max(right, mx + 174 + 16);
      bottom = Math.max(bottom, my + 28 + 16);
    }
    bounds = positions.size ? { left, top, right, bottom } : null;
    drawEnvelopes();
    minimap();
  }
  function drawEnvelopes() {
    const layer = $("#envelopes");
    layer.replaceChildren();
    if (!linked() || !bounds) return;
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
          el(
            "small",
            null,
            kafka ? "S3Stream · offsets" : "Parquet · snapshots",
          ),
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
    bounds = {
      left: Math.min(bounds.left, frame.left - 12),
      right: Math.max(bounds.right, frame.right + 12),
      top: Math.min(bounds.top, frame.top - 10),
      bottom: Math.max(bounds.bottom, frame.bottom + 12),
    };
  }
  // Reuse the buttons so a live refresh preserves keyboard focus and scrolling.
  const choices = new Map();
  function renderChoices() {
    if (!chooser.open) return;
    const query = search.value.trim().toLowerCase();
    const removed = new Set(choices.keys());
    let visible = 0;
    for (const c of graphClients) {
      const key = clientKey(c);
      removed.delete(key);
      let button = choices.get(key);
      if (!button) {
        button = el("button", "consumer-option");
        button.onclick = () => {
          closeChoices();
          focusClient(key);
        };
        choices.set(key, button);
        list.append(button);
      }
      const id = position(c);
      const name = [c.consumer, c.instance].filter(Boolean).join(" · ");
      const state = c.position_expired
        ? "Expired"
        : c.current
          ? "Processing"
          : c.lag_source === "checkpoint"
            ? "Checkpoint"
            : "Processed";
      const lag = c.kafka
        ? c.kafka.lag
        : c.diverged
          ? "Diverged"
          : c.revisions_behind == null
            ? "Lag unknown"
            : c.revisions_behind === 0
              ? "At head"
              : c.revisions_behind.toLocaleString("en-US") + " behind";
      const details = [
        c.engine,
        c.kafka?.topic || c.reference,
        c.kafka ? groupPosition(c.kafka) : state + " " + id,
        id && !positions.has(id) && "Outside window",
      ]
        .filter(Boolean)
        .join(" · ");
      button.title = name + " · " + details + " · " + lag;
      button.setAttribute("aria-pressed", String(key === selectedClient));
      button.hidden = !button.title.toLowerCase().includes(query);
      if (!button.hidden) visible++;
      button.replaceChildren(
        el("b", null, name),
        el("span", null, lag),
        el("small", null, details),
      );
    }
    for (const key of removed) {
      choices.get(key).remove();
      choices.delete(key);
    }
    const empty = $("#consumer-empty");
    empty.hidden = visible > 0;
    empty.textContent = !graphClients.length
      ? "No consumer positions"
      : "No matches";
  }
  function closeChoices() {
    chooser.open = false;
    chooser.querySelector("summary").focus({ preventScroll: true });
  }
  chooser.ontoggle = () => {
    if (!chooser.open) return;
    search.value = "";
    renderChoices();
    list.scrollTop = 0;
    search.focus({ preventScroll: true });
  };
  search.oninput = renderChoices;
  chooser.onkeydown = (e) => {
    if (!chooser.open) return;
    if (e.key === "Escape") {
      e.preventDefault();
      e.stopPropagation();
      closeChoices();
    } else if (e.key === "Enter" && e.target === search) {
      e.preventDefault();
      list.querySelector("button:not([hidden])")?.click();
    } else if (["ArrowDown", "ArrowUp"].includes(e.key)) {
      e.preventDefault();
      const items = [search, ...list.querySelectorAll("button:not([hidden])")];
      const index = items.indexOf(e.target) + (e.key === "ArrowDown" ? 1 : -1);
      items[clamp(index, 0, items.length - 1)].focus();
    }
  };
  for (const event of ["pointerdown", "focusin"]) {
    document.addEventListener(event, (e) => {
      if (!chooser.contains(e.target)) chooser.open = false;
    });
  }

  function focusClient(key, anchor = "") {
    const c = graphClients.find((c) => clientKey(c) === key);
    if (!c) return;
    panel.scrollTop = 0;
    window.recordDatasetView(data.dataset);
    if (c.kafka && !topic()) window.recordDatasetView("kafka:" + c.kafka.topic);
    selectedClient = key;
    selectedAnchor = anchor;
    const id = focusedPosition(c);
    selection = positions.has(id) ? id : "";
    if (
      !selection &&
      !topic() &&
      (id ||
        (c.kafka &&
          !c.kafka.stale &&
          c.kafka.partitions.some((p) => p.committed != null))) &&
      data.total > data.revisions.length &&
      windowSize.value !== "500"
    ) {
      windowSize.value = "500";
      updateUrl();
      load(true, key);
      return;
    }
    if (selection) center(id);
    follow = false;
    inspect();
    if (window.innerWidth <= 810) panel.scrollIntoView({ block: "nearest" });
  }

  function select(id, move = true) {
    if (!positions.has(id)) return;
    window.recordDatasetView(data.dataset);
    panel.scrollTop = 0;
    selectedClient = "";
    selectedAnchor = "";
    selection = id;
    follow = false;
    if (move) center(id);
    inspect();
    if (window.innerWidth <= 810) panel.scrollIntoView({ block: "nearest" });
  }

  function inspect() {
    renderChoices();
    const selectedBatch = byId.get(selection)?.materialization;
    for (const [id, p] of positions) {
      const batch = byId.get(id)?.materialization;
      p.element.setAttribute("aria-pressed", String(id === selection));
      p.element.classList.toggle(
        "related",
        !!(
          (batch?.partitions.length && batch.snapshot === selection) ||
          (selectedBatch?.partitions.length && selectedBatch.snapshot === id)
        ),
      );
    }
    for (const m of clients.values())
      m.button.setAttribute(
        "aria-pressed",
        String(
          m.groupKey === selectedClient &&
            (!selectedAnchor || m.id === selection),
        ),
      );
    const fragment = document.createDocumentFragment();
    function section(title, count) {
      const box = el("section"),
        h = el("h3", null, title);
      if (count !== undefined) h.append(el("span", null, count));
      box.append(h);
      fragment.append(box);
      return box;
    }
    function facts(box, entries) {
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
      box.append(dl);
    }
    const c = graphClients.find((c) => clientKey(c) === selectedClient);
    if (c?.kafka) {
      const info = c.kafka;
      const box = section("Kafka consumer group");
      box.append(
        el("strong", "revision-name", c.consumer),
        el("p", null, `${c.reference} · ${info.topic}`),
      );
      const anchor = info.anchors.find((item) => item.id === selection);
      facts(box, [
        ["Offset lag", info.lag],
        ...(topic()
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
                anchor ? cursorLabel(anchor) : groupPosition(info),
              ],
              ["Batch first written in", anchor?.snapshot, true],
              ["Table coverage", info.position],
              ["Last sample", info.stale ? "Stale" : "Observed"],
            ]),
      ]);
      const partition = section("Committed offsets", info.partitions.length);
      if (topic())
        partition.append(
          el("p", null, "Committed next / latest log end"),
        );
      for (const p of info.partitions)
        facts(partition, [
          [
            `Partition ${p.partition}`,
            `${p.committed ?? "Unknown"} / ${p.end ?? "Unknown"}`,
          ],
          ...(topic()
            ? [
                ["Lag", info.stale ? "Stale" : (p.lag ?? "Unknown")],
                ["Retention gap", p.gap && p.gap !== "0" ? p.gap : null],
              ]
            : []),
        ]);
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
    } else if (c) {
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
          c.lag_source === "checkpoint"
            ? "Processed (checkpoint)"
            : "Processed",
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
        [
          "Revisions behind",
          c.revisions_behind?.toLocaleString("en-US") ?? "—",
        ],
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
    } else if (byId.get(selection)?.materialization) {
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
    } else if (topic() && byId.has(selection)) {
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
      const ranges = section("Partition offsets", n.partitions.length);
      ranges.append(el("p", null, "Log start → exclusive log end"));
      for (const p of n.partitions)
        facts(ranges, [
          [
            `Partition ${p.partition}`,
            `${p.earliest ?? "Unknown"} → ${p.end ?? "Unknown"}`,
          ],
        ]);
    } else if (byId.has(selection)) {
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
        const stale =
          data.as_of_ms - broker.observed_ms > broker.stale_after_ms;
        const cache = section("Broker cache", broker.broker);
        const samples = (hit, miss) =>
          `${hit?.toLocaleString("en-US") ?? "?"} hit / ${miss?.toLocaleString("en-US") ?? "?"} miss`;
        facts(cache, [
          ["WAL cache", bytes(broker.wal_cache_bytes)],
          ["Block cache", bytes(broker.block_cache_bytes)],
          ["Log read samples", samples(broker.log_hits, broker.log_misses)],
          [
            "Block read samples",
            samples(broker.block_hits, broker.block_misses),
          ],
          ["Sample", stale ? "Stale" : fmt(broker.observed_ms) + " UTC"],
        ]);
        cache.append(el("p", null, "Broker-wide measurements"));
      }
    }
    const pointers = section(
      topic()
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
      const label = topic()
        ? fmt(byId.get(r.head).timestamp_ms) + " UTC"
        : r.head;
      b.append(
        icon(topic() ? "branch" : r.kind),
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
      topic() ? "Consumer groups" : "Consumers",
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
              ? groupPosition(c.kafka)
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
        c.kafka ? groupPosition(c.kafka) : id,
      ]
        .filter(Boolean)
        .join(" · ");
      b.onclick = () => focusClient(key);
      consumers.append(b);
    }
    if (!graphClients.length)
      consumers.append(el("p", null, "No consumer positions"));
    const top = panel.scrollTop;
    panel.replaceChildren(fragment);
    panel.scrollTop = top;
  }

  function minimap() {
    ctx.clearRect(0, 0, mini.width, mini.height);
    mini.hidden = !bounds;
    if (!bounds) return;
    const { left, right, top, bottom } = bounds;
    const sx = 380 / (right - left),
      sy = 90 / (bottom - top);
    mapTransform = { left, top, sx, sy };
    const mx = (a) => 10 + (a - left) * sx,
      my = (b) => 11 + (b - top) * sy;
    const palette = getComputedStyle(board);
    const colorOf = (name) => palette.getPropertyValue(name).trim();
    for (const [id, p] of positions) {
      const node = byId.get(id);
      const parent = positions.get(
        node.materialization
          ? node.materialization.partitions.length
            ? node.materialization.snapshot
            : null
          : node.parent,
      );
      const color = node.materialization
        ? colorOf(node.materialization.pending ? "--buffer" : "--offset-range")
        : p.lane
          ? colorOf("--violet")
          : colorOf("--blue");
      const px = mx(p.x + W / 2),
        py = my(p.y + H / 2);
      if (parent) {
        ctx.strokeStyle = color;
        ctx.lineWidth = 2;
        ctx.setLineDash(node.materialization ? [3, 3] : []);
        ctx.beginPath();
        ctx.moveTo(mx(parent.x + W / 2), my(parent.y + H / 2));
        ctx.lineTo(px, py);
        ctx.stroke();
        ctx.setLineDash([]);
      }
      ctx.fillStyle = color;
      ctx.fillRect(px - 1.5, py - 3, 3, 6);
    }
    for (const marker of clients.values()) {
      const p = positions.get(marker.id);
      ctx.fillStyle = colorOf(p.kafka ? "--kafka" : "--aqua");
      ctx.fillRect(mx(p.x + W / 2) - 3, my(p.y + H / 2) + 6, 6, 7);
    }
    const l = clamp(mx(-x / scale), 1, 397),
      r = clamp(mx((board.clientWidth - x) / scale), 3, 399);
    const t = clamp(my(-y / scale), 1, 108),
      b = clamp(my((board.clientHeight - y) / scale), 3, 111);
    ctx.fillStyle = "rgba(64,120,240,.13)";
    ctx.strokeStyle = "#3461ca";
    ctx.lineWidth = 2;
    ctx.fillRect(l, t, r - l, b - t);
    ctx.strokeRect(l, t, r - l, b - t);
  }
  function camera() {
    world.style.transform =
      "translate(" + x + "px," + y + "px) scale(" + scale + ")";
    const grid = Math.max(8, 20 * scale);
    board.style.setProperty("--grid", grid + "px");
    board.style.backgroundPosition =
      x - grid / 2 + "px " + (y - grid / 2) + "px";
    $('[data-action="normal"]').textContent =
      scale < 0.1
        ? (scale * 100).toFixed(1) + "%"
        : Math.round(scale * 100) + "%";
    minimap();
  }
  function recent(animate = false) {
    const tip = positions.get(latest);
    if (!tip) return;
    const width = board.clientWidth,
      height = board.clientHeight;
    if (linked() && bounds) {
      const old = world.style.transform;
      scale = Math.min(
        1.15,
        (width - 44) / (bounds.right - bounds.left),
        (height - 110) / (bounds.bottom - bounds.top),
      );
      if (scale < 0.6) {
        scale = Math.min(0.93, (width - 24) / 500);
        x = width / 2 - (tip.homeX + W / 2 - 125) * scale;
        y = height - 92 - bounds.bottom * scale;
      } else {
        x = width / 2 - ((bounds.left + bounds.right) * scale) / 2;
        y = height / 2 - ((bounds.top + bounds.bottom) * scale) / 2;
      }
      camera();
      if (animate && old && !prefersReduced.matches)
        world.animate(
          [{ transform: old }, { transform: world.style.transform }],
          { duration: 400, easing: "ease-in-out" },
        );
      return;
    }
    let count = width < 480 ? 2 : width < 640 ? 3 : 5;
    if (topic()) {
      // Fit the head and nearby group markers. A distant group can be followed
      // from the consumer picker without shrinking the graph to its full history.
      count = Math.min(count, 4);
      const marked = [...positions.values()].filter((p) => p.badges);
      for (const p of marked)
        count = Math.max(count, 1 + Math.round((tip.homeX - p.homeX) / DX));
      const maxVisible =
        1 + Math.max(0, Math.floor(((width - 56) / 0.63 - W) / DX));
      count = Math.min(count, maxVisible, positions.size);
    }
    scale = clamp((width - 55) / (DX * (count - 1) + W), 0.63, 1.06);
    if (data.revisions.length <= count) scale = Math.min(scale, 1);
    const visible = [...positions.values()].filter(
      (p) => p.homeX >= tip.homeX - (count - 1) * DX && p.lane <= 1,
    );
    const minX = Math.min(...visible.map((p) => p.homeX));
    const maxX = Math.max(...visible.map((p) => p.homeX)) + W;
    const minY = Math.min(...visible.map((p) => p.homeY));
    const maxY = Math.max(...visible.map((p) => p.homeY + H + p.badges * 31));
    const heightNeeded = maxY - minY + 40;
    if (topic())
      scale = Math.min(scale, 1, Math.max(0.65, (height - 94) / heightNeeded));
    const old = world.style.transform;
    x = width / 2 - ((minX + maxX) * scale) / 2;
    y = (height - heightNeeded * scale) / 2 + 28 * scale - minY * scale;
    camera();
    if (animate && old && !prefersReduced.matches)
      world.animate(
        [{ transform: old }, { transform: world.style.transform }],
        { duration: 400, easing: "ease-in-out" },
      );
  }
  function center(id) {
    const p = positions.get(id);
    if (!p) return;
    scale = Math.max(scale, 0.85);
    const stack = topic() ? markerSpace(p) : 0;
    if (stack)
      scale = Math.min(
        scale,
        Math.max(0.65, (board.clientHeight - 104) / (H + stack)),
      );
    const target = positions.get(byId.get(id)?.materialization?.snapshot);
    x =
      board.clientWidth / 2 -
      ((target ? (p.x + target.x) / 2 : p.x) + W / 2) * scale;
    y =
      board.clientHeight / 2 -
      ((target ? (p.y + target.y) / 2 : p.y) + (H + stack) / 2) * scale;
    camera();
  }
  function zoom(
    factor,
    px = board.clientWidth / 2,
    py = board.clientHeight / 2,
  ) {
    follow = false;
    const next = clamp(scale * factor, 0.001, 2.25);
    x = px - ((px - x) * next) / scale;
    y = py - ((py - y) * next) / scale;
    scale = next;
    camera();
  }

  function action(name) {
    follow = false;
    if (name === "in") zoom(1.25);
    if (name === "out") zoom(0.8);
    if (name === "normal") zoom(1 / scale);
    if (name === "fit" && bounds) {
      clearTimeout(soon);
      selectedClient = "";
      selectedAnchor = "";
      inspect();
      scale = Math.min(
        1.3,
        (board.clientWidth - 44) / (bounds.right - bounds.left),
        (board.clientHeight - 120) / (bounds.bottom - bounds.top),
      );
      x = board.clientWidth / 2 - ((bounds.left + bounds.right) * scale) / 2;
      y = board.clientHeight / 2 - ((bounds.top + bounds.bottom) * scale) / 2;
      camera();
    }
    if (name === "reset" || name === "recent") {
      selectedClient = "";
      selectedAnchor = "";
      follow = true;
      selection = latest;
      if (name === "reset") {
        offsets.clear();
        build();
      } else {
        recent();
        inspect();
      }
    }
  }

  function moveNode(id, dx, dy) {
    const p = positions.get(id);
    offsets.set(id, { x: dx, y: dy });
    p.x = p.homeX + dx;
    p.y = p.homeY + dy;
    redraw();
  }
  board.addEventListener("pointerdown", (e) => {
    if (
      e.button !== 0 ||
      drag ||
      e.target.closest(".zoom-strip,.marker,#minimap")
    )
      return;
    const node = e.target.closest(".node"),
      id = node?.dataset.id;
    const delta = offsets.get(id) || { x: 0, y: 0 };
    drag = {
      node,
      id,
      dx: delta.x,
      dy: delta.y,
      x,
      y,
      sx: e.clientX,
      sy: e.clientY,
      pointer: e.pointerId,
      moved: false,
    };
    board.setPointerCapture(e.pointerId);
  });
  board.addEventListener("pointermove", (e) => {
    if (!drag || drag.pointer !== e.pointerId) return;
    const dx = e.clientX - drag.sx,
      dy = e.clientY - drag.sy;
    if (!drag.moved && Math.hypot(dx, dy) < 4) return;
    follow = false;
    drag.moved = true;
    board.classList.add("dragging");
    if (drag.node) {
      drag.node.classList.add("held");
      moveNode(drag.id, drag.dx + dx / scale, drag.dy + dy / scale);
    } else {
      x = drag.x + dx;
      y = drag.y + dy;
      camera();
    }
  });
  function finish(e) {
    if (!drag || drag.pointer !== e.pointerId) return;
    board.classList.remove("dragging");
    if (drag.node) {
      drag.node.classList.remove("held");
      if (drag.moved) {
        const p = positions.get(drag.id);
        moveNode(
          drag.id,
          Math.round(p.x / 20) * 20 - p.homeX,
          Math.round(p.y / 20) * 20 - p.homeY,
        );
      } else if (e.type === "pointerup") select(drag.id, false);
    }
    drag = null;
  }
  for (const type of ["pointerup", "pointercancel", "lostpointercapture"])
    board.addEventListener(type, finish);
  board.addEventListener(
    "wheel",
    (e) => {
      if (chooser.contains(e.target)) return;
      e.preventDefault();
      const rect = board.getBoundingClientRect();
      zoom(
        e.deltaY > 0 ? 0.88 : 1 / 0.88,
        e.clientX - rect.left,
        e.clientY - rect.top,
      );
    },
    { passive: false },
  );
  board.onkeydown = (e) => {
    if (chooser.contains(e.target)) return;
    const delta = {
      ArrowLeft: [-20, 0],
      ArrowRight: [20, 0],
      ArrowUp: [0, -20],
      ArrowDown: [0, 20],
    }[e.key];
    if (!delta) return;
    e.preventDefault();
    follow = false;
    const id = e.target.closest(".node")?.dataset.id;
    if (id) {
      const previous = offsets.get(id) || { x: 0, y: 0 };
      moveNode(id, previous.x + delta[0], previous.y + delta[1]);
    } else {
      x -= delta[0] * 3;
      y -= delta[1] * 3;
      camera();
    }
  };
  function seek(e) {
    if (!mapTransform) return;
    follow = false;
    const rect = mini.getBoundingClientRect();
    const { left, top, sx, sy } = mapTransform;
    x =
      board.clientWidth / 2 -
      (left + (((e.clientX - rect.left) * 400) / rect.width - 10) / sx) * scale;
    y =
      board.clientHeight / 2 -
      (top + (((e.clientY - rect.top) * 112) / rect.height - 11) / sy) * scale;
    camera();
  }
  mini.onpointerdown = (e) => {
    mini.setPointerCapture(e.pointerId);
    seek(e);
  };
  mini.onpointermove = (e) => {
    if (mini.hasPointerCapture(e.pointerId)) seek(e);
  };
  $(".zoom-strip").onclick = (e) => {
    const name = e.target.closest("[data-action]")?.dataset.action;
    if (data && name) action(name);
  };
  new ResizeObserver(() => {
    if (data) {
      if (follow) recent();
      else camera();
    }
  }).observe(board);
  $("#enlarge").onclick = () => {
    const big = $("#lineage").classList.toggle("expanded-view");
    $("#enlarge").setAttribute("aria-pressed", String(big));
    $("#enlarge").title = big ? "Exit expanded view" : "Expand graph";
    $("#enlarge").setAttribute("aria-label", $("#enlarge").title);
  };
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && $("#lineage").classList.contains("expanded-view"))
      $("#enlarge").click();
  });

  function updateUrl() {
    url.searchParams.set("dataset", picker.value);
    url.searchParams.set("limit", windowSize.value);
    if (cluster()) url.searchParams.set("cluster", cluster());
    else url.searchParams.delete("cluster");
    if (cluster() && partition.value)
      url.searchParams.set("partition", partition.value);
    else url.searchParams.delete("partition");
    url.searchParams.delete("ref");
    history.replaceState(null, "", url);
  }
  async function load(reset = false, focus = "") {
    if (!picker.value) {
      message.hidden = false;
      message.textContent = "Dataset unavailable. Select a dataset and cluster.";
      return;
    }
    const previous = data;
    if (request && !reset) return;
    request?.abort();
    if (reset) {
      clearTimeout(soon);
      chooser.open = false;
      follow = !focus;
      selection = anchor = "";
      selectedClient = focus;
      selectedAnchor = "";
      graphClients = [];
      positions = new Map();
      revisionKey = null;
      data = null;
      offsets.clear();
      clients.clear();
      for (const id of [
        "#nodes",
        "#links",
        "#markers",
        "#inspector",
        "#envelopes",
      ])
        $(id).replaceChildren();
      $("#window-count").textContent = "";
      $("#as-of").textContent = "";
      mini.hidden = true;
      message.hidden = false;
      message.textContent = "Loading revisions…";
    }
    const job = new AbortController();
    request = job;
    const query = new URLSearchParams({
      dataset: picker.value,
      limit: windowSize.value,
    });
    try {
      if (cluster()) {
        query.set("cluster", cluster());
        const selected = partition.value || url.searchParams.get("partition");
        if (selected) query.set("partition", selected);
        if (!reset && previous?.window?.length)
          query.set("after", previous.window[0]);
      }
      const response = await fetch("./api/v1/lineage?" + query, {
        cache: "no-store",
        signal: AbortSignal.any([job.signal, AbortSignal.timeout(8000)]),
      });
      if (!response.ok && response.status === 400 && query.has("partition")) {
        if (job.signal.aborted) return;
        partition.value = "";
        updateUrl();
        return load(true, selectedClient);
      }
      if (!response.ok) throw Error("Lineage unavailable");
      let snapshot = await response.json();
      if (job.signal.aborted || drag) return;
      if (snapshot.format === "Kafka") {
        const ids =
          snapshot.partition_ids.map(String);
        if (partition.dataset.ids !== ids.join(",") || reset) {
          const selected = partition.value || url.searchParams.get("partition");
          partition.replaceChildren(
            new Option("All partitions", ""),
            ...ids.map((id) => new Option("Partition " + id, id)),
          );
          partition.dataset.ids = ids.join(",");
          partition.value = ids.includes(selected) ? selected : "";
        }
        snapshot = topicGraph(
          snapshot,
          reset ? null : previous,
          partition.value,
          Number(windowSize.value),
        );
      }
      const key = JSON.stringify([
        snapshot.total,
        snapshot.topic_id,
        snapshot.stale,
        snapshot.format,
        snapshot.window ?? snapshot.revisions,
        snapshot.references,
        snapshot.consumers,
        snapshot.table_topics,
      ]);
      data = snapshot;
      if (key !== revisionKey) {
        build();
        if (focus && selection) center(selection);
        revisionKey = key;
        document.dispatchEvent(new Event("lineage-updated"));
      }
      status();
    } catch (error) {
      if (job.signal.aborted) return;
      status("Refresh failed");
      if (!data) {
        message.hidden = false;
        message.textContent = "Could not load revisions. Refresh to retry.";
      }
      console.error(error);
    } finally {
      if (request === job) request = null;
    }
  }
  function toggle(on, refresh = true) {
    live = on;
    stream.setAttribute("aria-pressed", String(on));
    stream.querySelector("span").textContent = on ? "Pause" : "Go live";
    stream
      .querySelector("path")
      .setAttribute("d", on ? "M6 4h4v16H6ZM14 4h4v16h-4Z" : "M6 4v16l14-8Z");
    if (data) status();
    if (!refresh) return;
    if (on) {
      if (!selectedClient && !follow && selection === latest) follow = true;
      load();
    } else if (data) {
      request?.abort();
      clearTimeout(soon);
    }
  }
  stream.onclick = () => toggle(!live);
  $("#refresh").onclick = () => {
    load();
    document.dispatchEvent(new Event("lineage-updated"));
  };
  picker.onchange = () => {
    window.recordDatasetView(picker.value);
    partition.value = "";
    requestedRef = cluster() ? null : requestedRef;
    toggle(!!cluster(), false);
    updateUrl();
    load(true);
  };
  partition.onchange = () => {
    updateUrl();
    load(true, selectedClient);
  };
  windowSize.onchange = () => {
    updateUrl();
    load(true);
  };
  document.addEventListener("click", (e) => {
    const button = e.target.closest(".open-lineage");
    if (!button) return;
    const name = button.dataset.dataset,
      ref = button.dataset.ref;
    $("#lineage").scrollIntoView({ block: "start" });
    if (name === data?.dataset && button.dataset.cluster === cluster()) {
      if (topic()) {
        action("recent");
        toggle(true);
        return;
      }
      const pointer = data.references.find((r) => r.name === ref);
      if (pointer && positions.has(pointer.head)) {
        select(pointer.head);
        return;
      }
    }
    if (!choose(name, button.dataset.cluster)) {
      // A topic first seen after this page loaded may only be in the refreshed table.
      const dest = new URL(location.href);
      dest.searchParams.set("dataset", name);
      dest.searchParams.delete("partition");
      if (button.dataset.cluster)
        dest.searchParams.set("cluster", button.dataset.cluster);
      else dest.searchParams.delete("cluster");
      location.assign(dest);
      return;
    }
    requestedRef = ref;
    picker.onchange();
  });
  setInterval(() => {
    if (
      live &&
      !document.hidden &&
      !drag &&
      !document.querySelector("dialog[open]")
    )
      load();
  }, 1500);
  if (cluster()) toggle(true, false);
  load(true);
}
