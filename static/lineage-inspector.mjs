import { el, project, icon } from "./lineage-view.mjs";
import { inspectorDetails, inspectorLinks } from "./lineage-details.mjs";
export function renderInspector(panel, graph, state, { select, focusClient }) {
  const { positions } = graph;
  const sections = [];
  function section(title, count) {
    const box = el("section"),
      h = el("h3", null, title);
    if (count !== undefined) h.append(el("span", null, count));
    box.append(h);
    sections.push(box);
    return box;
  }
  function factList(entries) {
    const dl = el("dl");
    for (const [name, value, link] of entries) {
      if (value === undefined || value === null) continue;
      const dd = el("dd");
      if (link && positions.has(value)) {
        const b = el("button", null, value);
        b.onclick = () => select(value);
        dd.append(b);
      } else dd.textContent = value === "" ? "—" : value;
      dl.append(el("dt", null, name), dd);
    }
    return dl;
  }
  function facts(box, entries) {
    box.append(factList(entries));
  }
  // A live topic can have hundreds of partition rows. Keep their layout
  // and text nodes while the values change, including when following a group.
  function partitionRows(title, note, rows) {
    const prior = panel.children[sections.length];
    const reuse =
      prior?.dataset.partitions === title &&
      prior.childElementCount === rows.length + 2;
    const box = reuse ? prior : section(title, rows.length);
    if (reuse) sections.push(box);
    else {
      box.dataset.partitions = title;
      box.append(el("p", null, note));
    }
    for (const [i, entries] of rows.entries()) {
      if (!reuse) {
        facts(box, entries);
        continue;
      }
      const dl = box.children[i + 2];
      const values = entries.flat();
      if (dl.childElementCount !== values.length) {
        dl.replaceWith(factList(entries));
        continue;
      }
      for (const [j, value] of values.entries()) {
        const text = dl.children[j].firstChild;
        if (text.data !== value) text.data = value;
      }
    }
  }
  for (const model of inspectorDetails(graph, state)) {
    if (model.rows) {
      partitionRows(model.title, model.note, model.rows);
      continue;
    }
    const box = section(model.title, model.count);
    if (model.name) box.append(el("strong", "revision-name", model.name));
    if (model.code) box.append(el("code", "revision-name", model.code));
    if (model.caption) box.append(el("p", null, model.caption));
    for (const item of model.items) {
      if (item.entries) facts(box, item.entries);
      else if (item.partition != null)
        box.append(el("p", "partition-label", "Partition " + item.partition));
      else if (item.label) {
        const b = el(
          "button",
          item.client ? "lineage-row client" : "lineage-row",
          item.label,
        );
        b.onclick = () =>
          item.client ? focusClient(item.client, item.id) : select(item.id);
        box.append(b);
      } else box.append(el("p", null, item.text));
    }
  }
  for (const { title, rows, empty } of inspectorLinks(graph, state)) {
    const box = section(title, rows.length);
    for (const row of rows) {
      const b = el(
        "button",
        "lineage-row " + row.kind + (row.selected ? " selected" : ""),
      );
      const name = el("span");
      name.append(el("b", null, row.name));
      if (row.detail) name.append(el("small", null, row.detail));
      b.append(
        row.client ? project(row.engine, "consumers") : icon(row.icon),
        name,
        el("code", null, row.label),
      );
      b.disabled = !!row.disabled;
      b.title = row.title;
      b.onclick = () => (row.client ? focusClient(row.client) : select(row.id));
      box.append(b);
    }
    if (!rows.length) box.append(el("p", null, empty));
  }
  const top = panel.scrollTop;
  for (const [index, box] of sections.entries()) {
    const current = panel.children[index];
    if (!current) panel.append(box);
    else if (current !== box) current.replaceWith(box);
  }
  while (panel.children.length > sections.length)
    panel.lastElementChild.remove();
  panel.scrollTop = top;
}
