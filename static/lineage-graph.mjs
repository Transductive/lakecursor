import { queueLayout } from "./queue-layout.mjs";
import { PartitionView } from "./partition-view.mjs";
import { drawEdges } from "./lineage-edges.mjs";
import { GraphCamera } from "./lineage-camera.mjs";
import { GraphInteractions } from "./lineage-interactions.mjs";
import {
  GraphSelection,
  projectGraph,
  markerSpace,
  W,
  H,
} from "./lineage-state.mjs";
import { renderNodes } from "./lineage-nodes.mjs";
import { renderInspector } from "./lineage-inspector.mjs";
import { bindConsumerPicker } from "./lineage-picker.mjs";
import { clientKey, project } from "./lineage-view.mjs";
import { readerPosition } from "./lineage-layout.mjs";

const $ = (selector) => document.querySelector(selector);
const laneColor = (lane) =>
  ["var(--accent)", "var(--violet)", "var(--aqua)", "var(--gold)"][lane % 4];
export class RevisionGraph {
  offsets = new Map();
  clients = new Map();
  selection = new GraphSelection();
  panel = $("#inspector");
  message = $(".graph-message");
  constructor(board, expand) {
    this.board = board;
    this.expand = expand;
    this.queues = new PartitionView(
      $("#nodes"),
      $("#links"),
      (partition, keepGroup) =>
        this.choosePartition(
          partition,
          keepGroup ? this.selection.state.client : "",
        ),
      (key, partition) => this.choosePartition(partition, key),
    );
    this.camera = new GraphCamera(
      board,
      $("#world"),
      $("#minimap"),
      $('[data-action="normal"]'),
    );
    const chooser = $("#consumer-picker");
    this.choices = bindConsumerPicker(
      chooser,
      $("#consumer-search"),
      $("#consumer-options"),
      $("#consumer-empty"),
      this.focusClient,
    );
    this.interactions = new GraphInteractions({
      board,
      nodes: $("#nodes"),
      chooser,
      camera: this.camera,
      offsets: this.offsets,
      manual: () => this.manual(),
      position: (id) => this.graph.positions.get(id),
      moveNode: (id, x, y) => this.moveNode(id, x, y),
      select: (id, move) => this.activate(id, move),
    });
    $(".zoom-strip").onclick = (e) => {
      const name = e.target.closest("[data-action]")?.dataset.action;
      if (this.graph && name) this.action(name);
    };
    new ResizeObserver(() => {
      if (!this.graph) return;
      if (this.graph.queue ? this.queueFit : this.selection.state.follow)
        this.camera.recent();
      else this.camera.apply(this.camera.view);
    }).observe(board);
    $("#enlarge").onclick = () => {
      const big = $("#lineage").classList.toggle("expanded-view");
      $("#enlarge").setAttribute("aria-pressed", String(big));
      $("#enlarge").title = big ? "Exit expanded view" : "Expand graph";
      $("#enlarge").setAttribute("aria-label", $("#enlarge").title);
    };
    document.addEventListener("keydown", (e) => {
      if (
        e.key === "Escape" &&
        $("#lineage").classList.contains("expanded-view")
      )
        $("#enlarge").click();
    });
  }
  reset(client) {
    this.interactions.cancel();
    this.camera.clear();
    this.queues.clear();
    $("#queue-scale").hidden = true;
    this.queueFit = true;
    this.graph = null;
    this.selection.reset(client);
    this.choices(null, "");
    this.offsets.clear();
    this.clients.clear();
    for (const id of [
      "#nodes",
      "#links",
      "#markers",
      "#inspector",
      "#envelopes",
      "#window-count",
      "#as-of",
    ])
      $(id).replaceChildren();
    this.message.hidden = false;
    this.message.textContent = "Loading revisions…";
  }
  build(data, { live = false, ref, queues = false } = {}) {
    const showQueues = queues && data.format === "Kafka";
    this.board.classList.toggle("queue-mode", showQueues);
    $("#queue-scale").hidden = !showQueues;
    $('[data-action="fit"]').title = showQueues
      ? "Fit topic and groups"
      : "Fit all revisions";
    $('[data-action="recent"]').title = showQueues
      ? "Return to topic"
      : "Focus latest revisions";
    if (showQueues) return this.buildQueues(data);
    const old = this.graph?.positions ?? new Map();
    const previous = this.selection.state.id;
    const graph = projectGraph(data, old, this.offsets);
    this.graph = graph;
    const { topic, linked, positions, latest } = graph;
    for (const id of this.offsets.keys())
      if (!positions.has(id)) this.offsets.delete(id);
    const head = ref && data.references.find((r) => r.name === ref)?.head;
    const focusRef = head && positions.has(head) && head !== latest;
    const state = this.selection.update(
      graph,
      focusRef ? { type: "revision", id: head } : { type: "refresh" },
    );
    $("#kafka-graph-key").hidden = !linked;
    $("#kafka-group-key").hidden = !linked && !topic;
    $("#topic-key").hidden = !topic;
    $("#partition-filter").hidden = !topic;
    this.board.classList.toggle("standalone-topic", topic);
    this.board.classList.toggle("linked-topic", linked);
    renderNodes($("#nodes"), $("#markers"), {
      ...graph,
      old,
      clients: this.clients,
      selection: state.id,
      laneColor,
      focusClient: this.focusClient,
    });
    this.message.hidden = !!positions.size;
    this.message.textContent = topic
      ? "No partition samples yet"
      : "No revision metadata yet";
    $("#window-count").replaceChildren(
      project(data.format, "datasets"),
      graph.summary,
    );
    this.redraw();
    this.inspect();
    if (focusRef || (!old.size && state.client)) this.camera.center(state.id);
    else this.camera.track(state, previous, old, live);
  }
  buildQueues(data, focus = this.graph?.queue?.focus) {
    const graph = queueLayout(
      data,
      this.graph,
      this.offsets,
      focus,
      Number($("#tail").value),
    );
    const changed = this.graph?.latest !== graph.latest;
    if (changed) this.queueFit = true;
    this.graph = graph;
    for (const id of this.offsets.keys())
      if (!graph.positions.has(id)) this.offsets.delete(id);
    this.selection.update(graph, { type: "refresh" });
    this.board.classList.add("standalone-topic");
    this.board.classList.remove("linked-topic");
    $("#partition-filter").hidden = false;
    $("#window-count").replaceChildren(
      project("Kafka", "datasets"),
      graph.summary,
    );
    this.message.hidden = true;
    this.inspect();
    this.redraw();
    if (this.queueFit) this.camera.fit();
  }
  activate(id, move) {
    if (this.graph.queue) {
      if (id !== this.graph.latest) return this.focusClient(id);
      return this.choosePartition(undefined);
    }
    this.select(id, move);
  }
  choosePartition(partition, key = "") {
    this.selection.update(
      this.graph,
      key
        ? { type: "client", key }
        : { type: "revision", id: this.graph.latest },
    );
    window.recordDatasetView(this.graph.data.dataset);
    this.panel.scrollTop = 0;
    this.buildQueues(this.graph.data, partition ?? null);
  }
  redraw() {
    if (this.graph.queue) {
      this.camera.draw(this.graph, this.clients, this.queues.draw(this.graph));
      return;
    }
    const bounds = drawEdges($("#links"), $("#envelopes"), {
      ...this.graph,
      clients: this.clients,
      W,
      H,
      laneColor,
      markerSpace,
    });
    this.camera.draw(this.graph, this.clients, bounds);
  }
  inspect() {
    const {
      id: selection,
      client: selectedClient,
      anchor: selectedAnchor,
    } = this.selection.state;
    const { positions, byId } = this.graph;
    const clients = this.clients;
    this.choices(this.graph, selectedClient);
    if (this.graph.queue) {
      this.queues.render(this.graph, selectedClient);
    } else {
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
    }
    renderInspector(this.panel, this.graph, this.selection.state, {
      select: this.select,
      focusClient: this.focusClient,
    });
  }
  focusClient = (key, anchor = "") => {
    const { graphClients, data, topic } = this.graph;
    const c = graphClients.find((c) => clientKey(c) === key);
    if (!c) return;
    window.recordDatasetView(data.dataset);
    if (c.kafka && !topic) window.recordDatasetView("kafka:" + c.kafka.topic);
    const state = this.selection.update(this.graph, {
      type: "client",
      key,
      anchor,
    });
    if (
      !state.id &&
      !topic &&
      data.total > data.revisions.length &&
      (readerPosition(c) ||
        (c.kafka &&
          !c.kafka.stale &&
          c.kafka.partitions.some((p) => p.committed != null))) &&
      this.expand(key)
    )
      return;
    this.showSelection(true);
  };
  select = (id, move = true) => {
    if (!this.graph?.positions.has(id)) return;
    window.recordDatasetView(this.graph.data.dataset);
    this.selection.update(this.graph, { type: "revision", id });
    this.showSelection(move);
  };
  showSelection(move) {
    this.camera.cancel();
    this.panel.scrollTop = 0;
    if (move && (!this.graph.queue || !this.queueFit))
      this.camera.center(this.selection.state.id);
    this.inspect();
    if (window.innerWidth <= 810)
      this.panel.scrollIntoView({ block: "nearest" });
  }
  manual() {
    this.queueFit = false;
    this.camera.cancel();
    this.selection.update(this.graph, { type: "manual" });
  }
  action(name) {
    this.manual();
    switch (name) {
      case "in":
        return this.camera.zoom(1.25);
      case "out":
        return this.camera.zoom(0.8);
      case "normal":
        return this.camera.zoom(1 / this.camera.view.scale);
      case "fit":
        this.queueFit = true;
        this.selection.update(this.graph, { type: "fit" });
        this.inspect();
        return this.camera.fit();
      case "reset":
        this.offsets.clear();
        this.selection.update(this.graph, { type: "latest" });
        this.queueFit = true;
        return this.build(this.graph.data, { queues: !!this.graph.queue });
      case "recent":
        this.queueFit = true;
        if (this.graph.queue) return this.choosePartition(undefined);
        this.selection.update(this.graph, { type: "latest" });
        this.camera.recent();
        this.inspect();
    }
  }
  moveNode(id, x, y) {
    const p = this.graph.positions.get(id);
    this.offsets.set(id, { x, y });
    p.x = p.homeX + x;
    p.y = p.homeY + y;
    this.redraw();
  }
}
