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
  if (
    [...picker.options].some((o) => o.value === url.searchParams.get("dataset"))
  ) {
    picker.value = url.searchParams.get("dataset");
    if (performance.getEntriesByType("navigation")[0]?.type === "navigate")
      window.recordDatasetView(picker.value);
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
  let selectedClient = "",
    latest = "",
    anchor = "";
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
      ["flink", "flink.png"], ["spark", "spark.ico"],
      ["iceberg", "iceberg.png"], ["hudi", "hudi.ico"],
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
    JSON.stringify([c.reference, c.consumer, c.instance]);
  const position = (c) => c.current || c.processed || c.checkpoint;
  const laneColor = (lane) =>
    ["var(--blue)", "var(--violet)", "var(--aqua)", "var(--gold)"][lane % 4];
  const clamp = (v, a, b) => Math.max(a, Math.min(v, b));
  function status(error) {
    const label = $("#as-of");
    label.classList.toggle("is-live", live && !error);
    label.textContent =
      error || (live ? "Live" : "Static") + " · " + fmt(data.as_of_ms) + " UTC";
  }

  // Trace from heads to parents. The main path gets the first lane, then
  // independent branch segments reuse empty lanes. No implicit edges by time.
  function layout(previous) {
    const nodes = new Map(data.revisions.map((r) => [r.id, r]));
    const branches = data.references.filter(
      (r) => r.kind === "branch" && nodes.has(r.head),
    );
    const primary = branches.find((r) => r.name === "main") || branches[0];
    latest = primary?.head || data.revisions[0]?.id || "";
    const used = [],
      result = new Map();
    const heads = [
      latest,
      ...branches.map((r) => r.head),
      ...data.revisions.map((n) => n.id),
    ];
    const children = new Set(data.revisions.map((n) => n.parent));
    let first;
    for (const tip of heads) {
      if (!nodes.has(tip) || result.has(tip)) continue;
      // Prefer tips over interior nodes for out-of-order backfills.
      if (
        tip !== latest &&
        children.has(tip) &&
        !branches.some((r) => r.head === tip)
      )
        continue;
      const chain = [];
      let id = tip;
      while (nodes.has(id) && !result.has(id) && chain.length < nodes.size) {
        chain.push(id);
        id = nodes.get(id).parent;
      }
      chain.reverse();
      const base = result.get(id);
      const start = base ? base.column + 1 : 1 - chain.length;
      const end = start + chain.length - 1;
      let lane = base ? base.lane : 0;
      while (used[lane]?.some(([a, b]) => a <= end && b >= start)) lane++;
      (used[lane] ??= []).push([start, end]);
      for (const [i, id] of chain.entries()) {
        const point = { column: start + i, lane };
        result.set(id, point);
        if (!first && previous.has(id))
          first = { point, old: previous.get(id) };
      }
    }
    // Preserve the coordinate system as older nodes leave the rolling window.
    const shift = first ? first.old.homeX - first.point.column * DX : 0;
    const maxMarkers = new Map();
    for (const client of data.consumers) {
      const id = position(client);
      maxMarkers.set(id, (maxMarkers.get(id) || 0) + 1);
    }
    const heights = used.map(() => DY);
    for (const [id, count] of maxMarkers) {
      const p = result.get(id);
      if (p) heights[p.lane] = Math.max(heights[p.lane], 140 + count * 31);
    }
    let top = 0;
    const lanes = heights.map((height) => {
      const prev = top;
      top += height;
      return prev;
    });
    for (const [id, p] of result) {
      const delta = offsets.get(id) || { x: 0, y: 0 };
      p.homeX = shift + p.column * DX;
      p.homeY = lanes[p.lane];
      p.x = p.homeX + delta.x;
      p.y = p.homeY + delta.y;
      p.badges = maxMarkers.get(id) || 0;
    }
    for (const id of offsets.keys()) if (!result.has(id)) offsets.delete(id);
    return result;
  }

  function build() {
    const old = positions;
    const previousSelection = selection;
    byId = new Map(data.revisions.map((n) => [n.id, n]));
    positions = layout(old);
    if (selectedClient) {
      const c = data.consumers.find((r) => clientKey(r) === selectedClient);
      if (!c) selectedClient = "";
      selection = c && positions.has(position(c)) ? position(c) : "";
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
    for (const c of data.consumers) {
      const id = position(c),
        key = clientKey(c),
        p = positions.get(id);
      if (!p) continue;
      present.add(key);
      let marker = clients.get(key);
      if (!marker) {
        const button = el("button", "marker");
        button.append(el("b", null, c.consumer));
        button.onclick = () => focusClient(key);
        marker = { button };
        clients.set(key, marker);
        $("#markers").append(button);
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
      marker.button.title =
        [c.consumer, c.engine, c.instance].filter(Boolean).join(" · ") +
        " · " +
        (c.current ? "Processing " : "Processed ") +
        id;
      marker.button.setAttribute("aria-label", marker.button.title);
    }
    for (const [key, marker] of clients) {
      if (!present.has(key)) {
        marker.button.remove();
        clients.delete(key);
      }
    }
    message.hidden = !!positions.size;
    message.textContent = "No revision metadata yet";
    const hudi = data.format.toLowerCase() === "hudi";
    $("#window-count").replaceChildren(
      project(data.format, "datasets"),
      (data.format || "Unspecified format") + " · " +
      positions.size +
      " of " +
      data.total +
      (hudi ? " completion instants" : " revisions"),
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
        top + (H + 40) * scale > board.clientHeight - 50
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
      button.style.transform =
        "translate(" + (p.x - 9) + "px," + (p.y + H + 9 + offset * 31) + "px)";
    }
    bounds = positions.size ? { left, top, right, bottom } : null;
    minimap();
  }
  // Reuse the buttons so a live refresh preserves keyboard focus and scrolling.
  const choices = new Map();
  function renderChoices() {
    if (!chooser.open) return;
    const query = search.value.trim().toLowerCase();
    const removed = new Set(choices.keys());
    let visible = 0;
    for (const c of data?.consumers || []) {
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
      const state = c.current
        ? "Processing"
        : c.lag_source === "checkpoint"
          ? "Checkpoint"
          : "Processed";
      const lag = c.diverged
        ? "Diverged"
        : c.revisions_behind == null
          ? "Lag unknown"
          : c.revisions_behind === 0
            ? "At head"
            : c.revisions_behind.toLocaleString("en-US") + " behind";
      const details = [
        c.engine, c.reference,
        state + " " + id,
        !positions.has(id) && "Outside window",
      ].filter(Boolean).join(" · ");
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
    empty.textContent = !data?.consumers.length ? "No consumer positions" : "No matches";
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

  function focusClient(key) {
    const c = data.consumers.find((c) => clientKey(c) === key);
    if (!c) return;
    panel.scrollTop = 0;
    window.recordDatasetView(data.dataset);
    selectedClient = key;
    const id = position(c);
    selection = positions.has(id) ? id : "";
    if (
      !selection &&
      id &&
      data.total > positions.size &&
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
    selection = id;
    follow = false;
    if (move) center(id);
    inspect();
    if (window.innerWidth <= 810) panel.scrollIntoView({ block: "nearest" });
  }

  function inspect() {
    renderChoices();
    for (const [id, p] of positions)
      p.element.setAttribute("aria-pressed", String(id === selection));
    for (const [key, m] of clients)
      m.button.setAttribute("aria-pressed", String(key === selectedClient));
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
    const c = data.consumers.find((c) => clientKey(c) === selectedClient);
    if (c) {
      const box = section("Consumer pointer");
      box.append(
        el("strong", "revision-name", c.consumer),
        el("p", null, [c.engine, c.instance, c.reference].filter(Boolean).join(" · ")),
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
        ["Processing lag", c.history_evicted ? "Unknown" : c.byte_lag],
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
            : n.toLocaleString("en-US", { maximumSignificantDigits: 4 }) + " rows/s";
        facts(batch, [
          [data.format.toLowerCase() === "hudi" ? "End instant" : "End snapshot", b.revision, true],
          [
            "File position",
            b.file_position == null ? null : b.file_position + (b.added_files == null ? "" : " of " + b.added_files),
          ],
          ["Input rows", b.input_rows?.toLocaleString("en-US")],
          [
            "Trigger duration",
            b.duration_ms == null ? null : b.duration_ms.toLocaleString("en-US") + " ms",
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
      if (c.checkpoint_expired)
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
    }
    const pointers = section(data.format.toLowerCase() === "hudi" ? "Timeline" : "Branches & tags", data.references.length);
    for (const r of data.references) {
      const b = el(
        "button",
        "lineage-row " + r.kind + (r.head === selection ? " selected" : ""),
      );
      const name = el("span");
      name.append(el("b", null, r.name));
      b.append(icon(r.kind), name, el("code", null, r.head));
      b.disabled = !positions.has(r.head);
      b.title =
        r.kind +
        " · " +
        r.name +
        " → " +
        r.head +
        (b.disabled ? " · Outside loaded revisions" : "");
      if (b.disabled) name.append(el("small", null, "Outside window"));
      b.onclick = () => select(r.head);
      pointers.append(b);
    }
    if (!data.references.length)
      pointers.append(el("p", null, "No references reported"));
    const consumers = section("Consumers", data.consumers.length);
    for (const c of data.consumers) {
      const key = clientKey(c),
        id = position(c);
      const b = el(
        "button",
        "lineage-row client" + (key === selectedClient ? " selected" : ""),
      );
      const name = el("span");
      name.append(
        el("b", null, c.consumer),
        el(
          "small",
          null,
          [
            c.instance,
            !id
              ? "No position"
              : !positions.has(id)
                ? "Outside window"
                : c.current
                  ? "Processing"
                  : "Processed",
          ]
            .filter(Boolean)
            .join(" · "),
        ),
      );
      b.append(project(c.engine, "consumers"), name, el("code", null, id || "—"));
      b.title = [c.consumer, c.engine, c.instance, c.reference, id]
        .filter(Boolean)
        .join(" · ");
      b.onclick = () => focusClient(key);
      consumers.append(b);
    }
    if (!data.consumers.length)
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
    for (const [id, p] of positions) {
      const parent = positions.get(byId.get(id).parent);
      const color = p.lane ? "#9265e3" : "#4678eb";
      const px = mx(p.x + W / 2),
        py = my(p.y + H / 2);
      if (parent) {
        ctx.strokeStyle = color;
        ctx.lineWidth = 2;
        ctx.beginPath();
        ctx.moveTo(mx(parent.x + W / 2), my(parent.y + H / 2));
        ctx.lineTo(px, py);
        ctx.stroke();
      }
      ctx.fillStyle = color;
      ctx.fillRect(px - 1.5, py - 3, 3, 6);
    }
    for (const marker of clients.values()) {
      const p = positions.get(marker.id);
      ctx.fillStyle = "#0ba991";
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
    const count = width < 480 ? 2 : width < 640 ? 3 : 5;
    scale = clamp((width - 55) / (DX * (count - 1) + W), 0.63, 1.06);
    if (positions.size <= count) scale = Math.min(scale, 1);
    const visible = [...positions.values()].filter(
      (p) => p.homeX >= tip.homeX - (count - 1) * DX && p.lane <= 1,
    );
    const minX = Math.min(...visible.map((p) => p.homeX));
    const maxX = Math.max(...visible.map((p) => p.homeX)) + W;
    const heightNeeded =
      Math.max(...visible.map((p) => p.homeY + H + p.badges * 31)) + 40;
    const old = world.style.transform;
    x = width / 2 - ((minX + maxX) * scale) / 2;
    y = (height - heightNeeded * scale) / 2 + 28 * scale;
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
    x = board.clientWidth / 2 - (p.x + W / 2) * scale;
    y = board.clientHeight / 2 - (p.y + H / 2) * scale;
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
    url.searchParams.delete("ref");
    history.replaceState(null, "", url);
  }
  async function load(reset = false, focus = "") {
    if (request && !reset) return;
    request?.abort();
    if (reset) {
      clearTimeout(soon);
      chooser.open = false;
      follow = !focus;
      selection = anchor = "";
      selectedClient = focus;
      positions = new Map();
      revisionKey = null;
      data = null;
      offsets.clear();
      clients.clear();
      for (const id of ["#nodes", "#links", "#markers", "#inspector"])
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
      const response = await fetch("./api/v1/lineage?" + query, {
        cache: "no-store",
        signal: AbortSignal.any([job.signal, AbortSignal.timeout(8000)]),
      });
      if (!response.ok) throw Error("Lineage unavailable");
      const snapshot = await response.json();
      if (job.signal.aborted || drag) return;
      const key = JSON.stringify([
        snapshot.total,
        snapshot.format,
        snapshot.revisions,
        snapshot.references,
        snapshot.consumers,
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
  function toggle(on) {
    live = on;
    stream.setAttribute("aria-pressed", String(on));
    stream.querySelector("span").textContent = on ? "Pause" : "Go live";
    stream
      .querySelector("path")
      .setAttribute("d", on ? "M6 4h4v16H6ZM14 4h4v16h-4Z" : "M6 4v16l14-8Z");
    if (data) status();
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
    toggle(false);
    updateUrl();
    load(true);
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
    if (name === data?.dataset) {
      const pointer = data.references.find((r) => r.name === ref);
      if (pointer && positions.has(pointer.head)) {
        select(pointer.head);
        return;
      }
    }
    picker.value = name;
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
  load(true);
}
