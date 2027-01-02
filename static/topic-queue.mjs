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
function handle(id, cls) {
  const button = el("button", "graph-handle " + cls);
  button.dataset.id = id;
  return button;
}

function text(node, value) {
  if (node.textContent !== value) node.textContent = value;
}

function createGroup(group, i, focus) {
  const { key, client } = group;
  const button = handle(key, "topic-group");
  const name = el("strong");
  name.append(icon("consumers"), el("span", null, client.consumer));
  const lag = el("small");
  button.append(name, lag);
  const pin = el("button", "queue-control group-pin");
  pin.onclick = () => focus(key);
  const color = colors[i % colors.length];
  for (const el of [button, pin]) {
    el.style.setProperty("--group", color);
    el.dataset.group = key;
  }
  const path = svg("path", {
    stroke: color,
    fill: "none",
    "stroke-width": 1.6,
  });
  return { key, button, lag, pin, path };
}

// Only the topic and group cards can move. A connector always starts at
// the lag reported for this group, even after dragging the cards around.
export class TopicQueue {
  constructor(nodes, links, focus) {
    Object.assign(this, { nodes, links, focus });
    const group = (target) => target?.closest?.("[data-group]")?.dataset.group;
    nodes.addEventListener("mouseover", (e) => {
      this.hover = group(e.target);
      this.trace();
    });
    nodes.addEventListener("mouseout", (e) => {
      this.hover = group(e.relatedTarget);
      this.trace();
    });
    nodes.addEventListener("focusin", (e) => {
      this.keyboard = e.target.matches(":focus-visible")
        ? group(e.target)
        : null;
      this.trace();
    });
    nodes.addEventListener("focusout", () => {
      this.keyboard = null;
      this.trace();
    });
  }
  clear() {
    this.signature = this.hover = this.keyboard = this.selected = null;
    this.cards = this.frame = this.ticks = null;
  }
  create({ data, latest, queue }) {
    this.hover = this.keyboard = null;
    this.frame = el("div", "topic-queue");
    const title = handle(latest, "topic-title");
    title.append(
      icon("datasets"),
      el("strong", null, data.topic),
      el("span", null, data.cluster),
    );
    title.title = data.cluster + " / " + data.topic;
    this.frame.append(title, el("div", "queue-caption", "Offsets behind"));
    const rail = el("div", "topic-rail");
    rail.style.top = queue.top + "px";
    rail.style.height = queue.bottom - queue.top + "px";
    this.ticks = Array.from({ length: 5 }, (_, i) => {
      const line = el("div", "topic-tick");
      line.style.top = i * 25 + "%";
      const value = el("span");
      line.append(value);
      rail.append(line);
      return value;
    });
    this.frame.append(rail);
    this.cards = queue.groups.map((group, i) =>
      createGroup(group, i, this.focus),
    );
    this.frame.append(...this.cards.map((c) => c.pin));
    this.nodes.replaceChildren(this.frame, ...this.cards.map((c) => c.button));
    this.links.replaceChildren(...this.cards.map((c) => c.path));
  }
  render(graph, selected) {
    const { queue, latest } = graph;
    const signature = JSON.stringify([latest, queue.groups.map((g) => g.key)]);
    if (this.signature !== signature) {
      this.signature = signature;
      this.create(graph);
    }
    this.selected = selected;
    const { start, end } = queue.scale;
    this.ticks.forEach((tick, i) => {
      const v = start + ((end - start) * BigInt(i)) / 4n;
      const full = v.toLocaleString("en-US");
      text(
        tick,
        v === 0n
          ? "Head · 0"
          : full.length > 17
            ? v.toLocaleString("en-US", { notation: "scientific" })
            : full,
      );
      tick.title = full + " offsets behind";
    });
    this.cards.forEach(({ button, pin, lag, key }, i) => {
      const g = queue.groups[i];
      const label =
        g.client.consumer +
        " · " +
        g.label +
        (g.clipped ? " · Beyond visible range" : "");
      text(lag, g.label);
      button.title = pin.title = label;
      pin.setAttribute("aria-label", label);
      button.setAttribute("aria-pressed", String(selected === key));
      button.classList.toggle("unplaced", g.lag == null);

      pin.classList.toggle("clipped", g.clipped);
    });
    this.trace();
  }
  trace() {
    const active = this.hover || this.keyboard || this.selected;
    for (const { key, path, pin, button } of this.cards ?? []) {
      const match = active === key;
      path.setAttribute("opacity", match ? "1" : active ? ".10" : ".52");
      pin.classList.toggle("traced", match);
      button.classList.toggle("traced", match);
    }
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
    const pins = [[], []];
    this.cards.forEach(({ button, path, pin, key }, i) => {
      const g = queue.groups[i],
        p = positions.get(key);
      place(button, p);
      pin.hidden = g.lag == null;
      if (pin.hidden) {
        path.removeAttribute("d");
        return;
      }
      const left = p.x + p.w / 2 < origin.x + origin.w / 2;
      // Offset coincident pins horizontally, preserving their lag coordinates.
      const side = pins[left ? 0 : 1];
      let lane = 0;
      while (
        side.some((p) => p.lane === lane && Math.abs(p.target - g.target) < 18)
      )
        lane++;
      side.push({ target: g.target, lane });
      const shift = (left ? -1 : 1) * lane * 18;
      pin.style.translate = shift + "px 0";
      const sx = origin.x + (left ? 0 : origin.w) + shift,
        sy = origin.y + g.target;
      const tx = p.x + (left ? p.w : 0),
        ty = p.y + p.h / 2;
      pin.classList.toggle("left", left);
      pin.style.top = g.target + "px";
      const middle = (sx + tx) / 2;
      path.setAttribute(
        "d",
        "M" +
          sx +
          " " +
          sy +
          " C" +
          middle +
          " " +
          sy +
          " " +
          middle +
          " " +
          ty +
          " " +
          tx +
          " " +
          ty,
      );
    });
    return bounds;
  }
}
