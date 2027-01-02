const $ = (selector, root = document) => root.querySelector(selector);
const $$ = (selector, root = document) => [...root.querySelectorAll(selector)];
const perPage = 12;
let page = 0,
  sortBy = "bytes",
  order = -1,
  busy = false,
  pending = false;
let live = sessionStorage.getItem("paused") !== "true";
const hiddenSeries = new Set();
const expanded = new Set();
const expandedCheckpoints = new Set();

// Explicit interactions only. Refreshing the DOM and restoring expanded
// rows must not turn background polling into a retention signal.
function recordDatasetView(dataset) {
  if (!document.body.hasAttribute("data-ui-behavior") || !dataset) return;
  fetch("./api/v1/storage/view", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ dataset }),
    referrerPolicy: "no-referrer",
    keepalive: true,
  })
    .then((response) => {
      if (!response.ok) console.warn("Could not record dataset view");
    })
    .catch(() => console.warn("Could not record dataset view"));
}

function keyOf(row) {
  const { name, instance, dataset, ref } = row.dataset;
  return JSON.stringify([name, instance, dataset, ref]);
}

function expandRow(row) {
  const detail = document.createElement("tr");
  detail.className = "expanded";
  const cell = detail.insertCell();
  cell.colSpan = row.cells.length;
  cell.append($("template", row).content.cloneNode(true));
  const checkpoint = $(".checkpoint-detail", cell);
  if (checkpoint) {
    const key = keyOf(row);
    checkpoint.open = expandedCheckpoints.has(key);
    checkpoint.ontoggle = () => {
      if (!checkpoint.isConnected) return;
      if (checkpoint.open) expandedCheckpoints.add(key);
      else expandedCheckpoints.delete(key);
    };
  }
  row.after(detail);
  $(".inspect", row).setAttribute("aria-expanded", "true");
}

function sortTable(by, descending) {
  order = descending || by !== sortBy || order === 1 ? -1 : 1;
  sortBy = by;
  filter();
}
function updateSortHeader() {
  const buttons = $$("th [data-sort]");
  if (buttons.length && !buttons.some(button => button.dataset.sort === sortBy)) {
    sortBy = buttons.some(button => button.dataset.sort === "bytes") ? "bytes" : "offsets";
    order = -1;
  }
  for (const button of buttons) {
    const selected = button.dataset.sort === sortBy;
    $("span", button).textContent = !selected ? "↕" : order < 0 ? "↓" : "↑";
    if (selected)
      button.parentElement.setAttribute(
        "aria-sort",
        order < 0 ? "descending" : "ascending",
      );
    else button.parentElement.removeAttribute("aria-sort");
  }
}

document.documentElement.classList.toggle(
  "dark",
  localStorage.getItem("theme") === "dark",
);
$("#theme").onclick = () => {
  const dark = document.documentElement.classList.toggle("dark");
  localStorage.setItem("theme", dark ? "dark" : "light");
};
const example = ["observation", "processed"].map(id => $("#" + id));
const iceberg = example.map(pre => pre.textContent);
const hudi = [
  {
    event_id: "hudi-observation-001", type: "revision.observed",
    dataset: "sales.orders_hudi", format: "Hudi", consumer: "orders-rollup",
    observed_head: true, revision_type: "instant",
    revision: "20261219144613271", parent: "20261219144522983",
  },
  {
    event_id: "hudi-read-001", type: "consumer.processed",
    dataset: "sales.orders_hudi", format: "Hudi", consumer: "orders-rollup",
    revision: "20261219144522983",
  },
].map(event => JSON.stringify(event, null, 2));
const delta = [
  {
    event_id: "delta-observation-001", type: "revision.observed",
    dataset: "sales.orders_delta", format: "Delta Lake", consumer: "orders-rollup",
    observed_head: true, revision_type: "version", revision: "42", parent: "41",
  },
  {
    event_id: "delta-read-001", type: "consumer.processed",
    dataset: "sales.orders_delta", format: "Delta Lake", consumer: "orders-rollup",
    engine: "Spark", revision: "41", spark_batch: { revision: "41", batch_id: 7 },
  },
].map(event => JSON.stringify(event, null, 2));
$("#sample-format").onchange = e => {
  const samples = {
    Iceberg: ["Observed snapshot", iceberg],
    Hudi: ["Observed write instant", hudi],
    "Delta Lake": ["Observed commit version", delta],
  };
  const [label, events] = samples[e.target.value];
  $("#sample-kind").textContent = label;
  example.forEach((pre, i) => { pre.textContent = events[i]; });
};
$("#endpoint").textContent = new URL("./api/v1/events", location.href).href;
$("body").addEventListener("click", async (event) => {
  const target = event.target;
  if (target.closest("[data-connect]")) $("#connect").showModal();
  if (target.matches("dialog") || target.closest(".close"))
    target.closest("dialog").close();
  const copy = target.closest("[data-copy]");
  if (copy) {
    const original = copy.innerHTML;
    try {
      await navigator.clipboard.writeText(
        $("#" + copy.dataset.copy).textContent,
      );
      copy.textContent = "Copied";
    } catch {
      copy.textContent = "Select the text to copy";
    }
    setTimeout(() => (copy.innerHTML = original), 1600);
  }
  const row = target.closest("tr[data-reader]");
  if (row && !target.closest(".open-lineage, a, form") && !window.getSelection().toString()) {
    const key = keyOf(row);
    if (expanded.delete(key)) {
      row.nextElementSibling.remove();
      $(".inspect", row).setAttribute("aria-expanded", "false");
    } else {
      expanded.add(key);
      recordDatasetView(row.dataset.dataset);
      expandRow(row);
    }
  }
  const sort = target.closest("[data-sort]");
  if (sort) sortTable(sort.dataset.sort, false);
  const largest = target.closest("[data-largest]");
  if (largest) {
    $("#search").value = $("#position").value = "";
    sortTable(largest.dataset.largest || "bytes", true);
    $(".list").scrollIntoView({ block: "start" });
  }
  const series = target.closest(".legend button");
  if (series) {
    const name = series.className;
    if (hiddenSeries.has(name)) hiddenSeries.delete(name);
    else {
      hiddenSeries.clear();
      hiddenSeries.add(name);
    }
    updateLegend();
  }
});

function updateLegend() {
  for (const button of $$(".legend button"))
    button.setAttribute(
      "aria-pressed",
      String(!hiddenSeries.has(button.className)),
    );
}

function showRows() {
  const query = $("#search").value.trim().toLowerCase();
  const position = $("#position")?.value;
  for (const detail of $$("tr.expanded")) detail.remove();
  const body = $(".list > .scroll > table > tbody");
  const rows = $$(":scope > tr", body);
  if ($("#position")) {
    updateSortHeader();
    // Compare exact counts, never the rounded labels. A missing value sorts last in either direction.
    rows.sort((a, b) => {
      const key = sortBy === "offset-pace" ? "offsetPace" : sortBy;
      const x = BigInt(a.dataset[key]),
        y = BigInt(b.dataset[key]);
      if (x === y) return 0;
      if (x < 0n || y < 0n) return x < 0n ? 1 : -1;
      return (x < y ? -1 : 1) * order;
    });
    body.append(...rows);
  }
  const matches = rows.filter((row) => {
    row.hidden = true;
    const revisions = row.dataset.kafka === "true" ? row.dataset.offsets : row.dataset.revisions;
    if (position === "behind" && !(Number(revisions) > 0)) return false;
    if (position === "at" && revisions !== "0") return false;
    if (position === "unknown" && revisions !== "-1") return false;
    if (position === "missing" && (row.dataset.kafka === "true" || row.dataset.bytes !== "-1")) return false;
    return (row.textContent + " " + (row.dataset.info || ""))
      .toLowerCase()
      .includes(query);
  });
  const total = matches.length;
  const pages = Math.ceil(total / perPage);
  page = Math.min(page, Math.max(0, pages - 1));
  const start = page * perPage;
  for (const row of matches.slice(start, start + perPage)) {
    row.hidden = false;
    if (row.hasAttribute("data-reader") && expanded.has(keyOf(row)))
      expandRow(row);
  }
  $(".empty").hidden = total !== 0;
  $("#clear").hidden = !rows.length;
  $(".empty [data-connect]").hidden = !!rows.length;
  $("footer").hidden = !total;
  $("#count").textContent =
    "Showing " +
    (start + 1) +
    "–" +
    Math.min(total, start + perPage) +
    " of " +
    total;
  $("#pages").textContent = page + 1 + " / " + pages;
  $("#prev").disabled = page === 0;
  $("#next").disabled = page + 1 >= pages;
}
function filter() {
  page = 0;
  showRows();
}
$("#prev").onclick = () => {
  page--;
  showRows();
};
$("#next").onclick = () => {
  page++;
  showRows();
};
$("#clear").onclick = () => {
  $("#search").value = "";
  if ($("#position")) $("#position").value = "";
  filter();
};
$("#search").oninput = filter;
if ($("#position")) $("#position").onchange = filter;
if ($("#range"))
  $("#range").onchange = () => {
    const url = new URL(location.href);
    url.searchParams.set("range", $("#range").value);
    history.replaceState(null, "", url);
    refresh();
  };

function chart() {
  const graph = $(".graph");
  if (!graph) return;
  const points = $$(".points span");
  const tooltip = $("#tooltip"),
    cursor = $(".cursor");
  let index = points.length - 1;
  function show(n) {
    index = Math.min(points.length - 1, Math.max(0, n));
    const x = (index / (points.length - 1)) * graph.clientWidth;
    cursor.style.left = x + "px";
    tooltip.style.left =
      Math.max(0, x + (x + 165 > graph.clientWidth ? -160 : 12)) + "px";
    tooltip.replaceChildren(points[index].cloneNode(true));
    tooltip.hidden = cursor.hidden = false;
  }
  graph.onpointermove = (ev) => {
    const bounds = graph.getBoundingClientRect();
    show(
      Math.round(
        ((ev.clientX - bounds.left) / bounds.width) * (points.length - 1),
      ),
    );
  };
  graph.onpointerleave = graph.onblur = () =>
    (tooltip.hidden = cursor.hidden = true);
  graph.onfocus = () => show(index);
  graph.onkeydown = (ev) => {
    if (ev.key === "ArrowLeft" || ev.key === "ArrowRight") {
      ev.preventDefault();
      show(index + (ev.key === "ArrowLeft" ? -1 : 1));
    }
  };
  updateLegend();
}

function indicate(error = false) {
  if (!$("#live")) return;
  $("#live span").textContent = error ? "Offline" : live ? "Live" : "Paused";
  $("#live").title = live
    ? "Pause automatic refresh"
    : "Refresh every 10 seconds";
  $("#live").classList.toggle("error", error);
  $("#live").setAttribute("aria-pressed", String(live));
}
async function refresh() {
  if (busy) {
    pending = true;
    return;
  }
  busy = true;
  $("#refresh").classList.add("busy");
  try {
    const url = location.href;
    const response = await fetch(url, {
      cache: "no-store",
      signal: AbortSignal.timeout(8000),
    });
    if (!response.ok) throw Error("Unavailable");
    const next = new DOMParser().parseFromString(
      await response.text(),
      "text/html",
    );
    if (!$("tbody", next)) throw Error("Invalid response");
    if (!$("dialog[open]")) {
      $("#panels").replaceChildren(...$("#panels", next).childNodes);
      // Source types can appear after the initial render, changing the columns.
      $(".list > .scroll > table").replaceWith($(".list > .scroll > table", next));
      if ($(".plot") && location.href === url)
        $(".plot").replaceWith($(".plot", next));
      chart();
      showRows();
    }
    indicate();
  } catch {
    indicate(true);
  } finally {
    busy = false;
    $("#refresh").classList.remove("busy");
    if (pending) {
      pending = false;
      refresh();
    }
  }
}
if ($("#live")) {
  $("#live").onclick = () => {
    live = !live;
    sessionStorage.setItem("paused", String(!live));
    indicate();
    if (live) refresh();
  };
  $("#refresh").onclick = refresh;
  setInterval(() => {
    if (
      live &&
      !document.hidden &&
      !$(
        "dialog[open], .graph:hover, #panels :focus-visible, tbody :focus-visible",
      )
    )
      refresh();
  }, 10000);
  indicate();
} else {
  $("#refresh").onclick = () => location.reload();
  document.addEventListener("lineage-updated", refresh);
}
chart();
showRows();
