import { clamp } from "./lineage-state.mjs";
import { readerPosition as position } from "./lineage-layout.mjs";
import { el, clientKey, groupPosition } from "./lineage-view.mjs";
export function consumerOption(c, positions, topic) {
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
    c.kafka ? groupPosition(c.kafka, topic) : state + " " + id,
    id && !positions.has(id) && "Outside window",
  ]
    .filter(Boolean)
    .join(" · ");
  return { name, lag, details };
}
export function bindConsumerPicker(chooser, search, list, empty, focusClient) {
  let graphClients = [],
    positions = new Map(),
    topic = false,
    selectedClient = "";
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
      const { name, lag, details } = consumerOption(c, positions, topic);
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
  return (graph, selected) => {
    if (!graph) {
      chooser.open = false;
      choices.clear();
      list.replaceChildren();
    }
    graphClients = graph?.graphClients ?? [];
    positions = graph?.positions ?? new Map();
    topic = graph?.topic ?? false;
    selectedClient = selected;
    renderChoices();
  };
}
