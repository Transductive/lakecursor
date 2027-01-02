import { drawEdges } from "./lineage-edges.mjs";
import { el, project, fmt, clientKey, groupPosition } from "./lineage-view.mjs";
import { renderInspector } from "./lineage-inspector.mjs";
import { renderNodes } from "./lineage-nodes.mjs";
import { datasetIndex, fetchGraph, graphKey } from "./lineage-source.mjs";
import {
  layoutGraph,
  kafkaGraphContent,
  placeKafkaBatches,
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
    const unavailable = new Option(
      "Dataset unavailable · select a dataset",
      "",
    );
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
    renderNodes($("#nodes"), $("#markers"), {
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
    });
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
    bounds = drawEdges($("#links"), $("#envelopes"), {
      data,
      positions,
      byId,
      clients,
      W,
      H,
      laneColor,
      markerSpace,
    });
    minimap();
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
        c.kafka ? groupPosition(c.kafka, topic()) : state + " " + id,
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
    renderInspector(panel, {
      data,
      positions,
      byId,
      graphClients,
      selection,
      selectedClient,
      select,
      focusClient,
    });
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
  // Pointer clicks are handled on drag completion. Delegate keyboard
  // activation so a reused card never holds an obsolete render closure.
  $("#nodes").onclick = (event) => {
    const node = event.target.closest(".node");
    if (node && event.detail === 0) select(node.dataset.id, false);
  };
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
  let refreshedAt = performance.now();
  async function load(reset = false, focus = "") {
    if (!picker.value) {
      message.hidden = false;
      message.textContent =
        "Dataset unavailable. Select a dataset and cluster.";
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
    try {
      const snapshot = await fetchGraph(
        {
          dataset: picker.value,
          cluster: cluster(),
          partition: partition.value || url.searchParams.get("partition"),
          limit: windowSize.value,
        },
        reset ? null : previous,
        AbortSignal.any([job.signal, AbortSignal.timeout(8000)]),
      );
      if (job.signal.aborted || drag) return;
      if (snapshot.format === "Kafka") {
        const ids = snapshot.partition_ids.map(String);
        if (partition.dataset.ids !== ids.join(",") || reset) {
          partition.replaceChildren(
            new Option("All partitions", ""),
            ...ids.map((id) => new Option("Partition " + id, id)),
          );
          partition.dataset.ids = ids.join(",");
          partition.value = String(snapshot.partition ?? "");
        }
      }
      const key = graphKey(snapshot);
      data = snapshot;
      if (key !== revisionKey) {
        build();
        if (focus && selection) center(selection);
        revisionKey = key;
        // The dataset list is a separate, much heavier HTML response.
        if (!topic() || performance.now() - refreshedAt >= 10000) {
          refreshedAt = performance.now();
          document.dispatchEvent(new Event("lineage-updated"));
        }
      }
      status();
    } catch (error) {
      if (job.signal.aborted) return;
      if (error.message.startsWith("Partition unavailable")) {
        // The topic may have been recreated with fewer partitions.
        partition.value = "";
        updateUrl();
        return load(true, selectedClient);
      }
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
