import { W, H, DX, markerSpace, clamp } from "./lineage-state.mjs";

export function zoomAt({ x, y, scale }, factor, px, py) {
  const next = clamp(scale * factor, 0.001, 2.25);
  return {
    x: px - ((px - x) * next) / scale,
    y: py - ((py - y) * next) / scale,
    scale: next,
  };
}

export function fitBounds({ left, right, top, bottom }, width, height) {
  const scale = clamp(
    Math.min((width - 44) / (right - left), (height - 120) / (bottom - top)),
    0.001,
    1.3,
  );
  return {
    x: width / 2 - ((left + right) * scale) / 2,
    y: height / 2 - ((top + bottom) * scale) / 2,
    scale,
  };
}

export class GraphCamera {
  view = { x: 0, y: 0, scale: 1 };
  #timer;
  constructor(board, world, mini, label) {
    Object.assign(this, { board, world, mini, label });
    this.ctx = mini.getContext("2d");
    document.addEventListener("themechange", () => this.minimap());
    this.reduced = matchMedia("(prefers-reduced-motion: reduce)");
  }
  cancel() {
    clearTimeout(this.#timer);
  }
  clear() {
    this.cancel();
    this.bounds = null;
    this.graph = null;
    this.mapTransform = null;
    this.mini.hidden = true;
  }
  draw(graph, clients, bounds) {
    this.graph = graph;
    this.clients = clients;
    this.bounds = bounds;
    this.minimap();
  }
  minimap() {
    const { mini, ctx, board, bounds, clients } = this;
    if (!this.graph || this.graph.queue || !bounds) {
      mini.hidden = true;
      this.mapTransform = null;
      return;
    }
    const { positions, byId } = this.graph;
    const { x, y, scale } = this.view;
    ctx.clearRect(0, 0, mini.width, mini.height);
    mini.hidden = false;

    const { left, right, top, bottom } = bounds;
    const sx = 380 / (right - left),
      sy = 90 / (bottom - top);
    this.mapTransform = { left, top, sx, sy };
    const mx = (a) => 10 + (a - left) * sx,
      my = (b) => 11 + (b - top) * sy;
    const palette = getComputedStyle(board);
    // Canvas needs the resolved color, including the active light-dark() branch.
    const accent = getComputedStyle(mini).color;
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
          : accent;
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
    ctx.fillStyle = accent;
    ctx.strokeStyle = accent;
    ctx.globalAlpha = 0.13;
    ctx.lineWidth = 2;
    ctx.fillRect(l, t, r - l, b - t);
    ctx.globalAlpha = 1;
    ctx.strokeRect(l, t, r - l, b - t);
  }
  apply(view, animate = false) {
    this.view = view;
    const { x, y, scale } = view;
    const { board, world } = this;
    const old = world.style.transform;
    world.style.transform =
      "translate(" + x + "px," + y + "px) scale(" + scale + ")";
    const grid = Math.max(8, 20 * scale);
    board.style.setProperty("--grid", grid + "px");
    board.style.backgroundPosition =
      x - grid / 2 + "px " + (y - grid / 2) + "px";
    this.label.textContent =
      scale < 0.1
        ? (scale * 100).toFixed(1) + "%"
        : Math.round(scale * 100) + "%";
    this.minimap();
    if (animate && old && !this.reduced.matches)
      world.animate(
        [{ transform: old }, { transform: world.style.transform }],
        { duration: 400, easing: "ease-in-out" },
      );
  }
  recent(animate = false) {
    if (!this.graph) return;
    if (this.graph.queue) return this.fit();
    const { positions, latest, topic, linked, data } = this.graph;
    const { bounds, board } = this;
    let scale, x, y;
    const tip = positions.get(latest);
    if (!tip) return;
    const width = board.clientWidth,
      height = board.clientHeight;
    if (linked && bounds) {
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
      this.apply({ x, y, scale }, animate);
      return;
    }
    let count = width < 480 ? 2 : width < 640 ? 3 : 5;
    if (topic) {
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
    if (topic)
      scale = Math.min(scale, 1, Math.max(0.65, (height - 94) / heightNeeded));

    x = width / 2 - ((minX + maxX) * scale) / 2;
    y = (height - heightNeeded * scale) / 2 + 28 * scale - minY * scale;
    this.apply({ x, y, scale }, animate);
  }
  center(id) {
    if (!this.graph) return;
    const { positions, byId, topic } = this.graph;
    const { board } = this;
    let { x, y, scale } = this.view;
    const p = positions.get(id);
    if (!p) return;
    if (this.graph.queue) {
      return this.apply({
        x: board.clientWidth / 2 - (p.x + p.w / 2) * scale,
        y: (board.clientHeight - 42) / 2 - (p.y + p.h / 2) * scale,
        scale,
      });
    }
    scale = Math.max(scale, 0.85);
    const stack = topic ? markerSpace(p) : 0;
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
    this.apply({ x, y, scale });
  }
  zoom(
    factor,
    px = this.board.clientWidth / 2,
    py = this.board.clientHeight / 2,
  ) {
    this.apply(zoomAt(this.view, factor, px, py));
  }
  fit() {
    if (this.bounds && this.graph?.queue) {
      const { left, right, top, bottom } = this.bounds;
      const w = this.board.clientWidth,
        h = this.board.clientHeight - 52;
      const scale = Math.min(
        1.16,
        (w - 28) / (right - left),
        (h - 24) / (bottom - top),
      );
      return this.apply({
        x: (w - (left + right) * scale) / 2,
        y: (h - (top + bottom) * scale) / 2,
        scale,
      });
    }
    if (this.bounds)
      this.apply(
        fitBounds(this.bounds, this.board.clientWidth, this.board.clientHeight),
      );
  }
  pan(x, y) {
    this.apply({ ...this.view, x, y });
  }
  seek(e) {
    if (!this.mapTransform) return;
    const { mini, board, mapTransform } = this;
    const { scale } = this.view;
    let x, y;
    const rect = mini.getBoundingClientRect();
    const { left, top, sx, sy } = mapTransform;
    x =
      board.clientWidth / 2 -
      (left + (((e.clientX - rect.left) * 400) / rect.width - 10) / sx) * scale;
    y =
      board.clientHeight / 2 -
      (top + (((e.clientY - rect.top) * 112) / rect.height - 11) / sy) * scale;
    this.pan(x, y);
  }
  track(state, previousId, old, live) {
    const { latest, positions, topic } = this.graph;
    const { board } = this;
    const { x, y, scale } = this.view;
    if (state.follow) {
      this.cancel();
      if (old.size && !old.has(latest) && live && !this.reduced.matches)
        this.#timer = setTimeout(() => this.recent(true), 340);
      else this.recent();
    } else if (state.client && state.id && state.id !== previousId && live) {
      const p = positions.get(state.id),
        left = x + p.x * scale,
        top = y + p.y * scale;
      this.cancel();
      if (
        left < 12 ||
        left + W * scale > board.clientWidth - 12 ||
        top < 30 ||
        top + (H + (topic ? markerSpace(p) : 40)) * scale >
          board.clientHeight - 50
      )
        this.#timer = setTimeout(
          () => this.center(state.id),
          this.reduced.matches ? 0 : 520,
        );
    }
  }
}
