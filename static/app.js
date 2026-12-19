const $ = (selector, root = document) => root.querySelector(selector);
const $$ = (selector, root = document) => [...root.querySelectorAll(selector)];
const perPage = 12;
let page = 0,
  order = 0,
  busy = false;
let live = sessionStorage.getItem("paused") !== "true";
const hiddenSeries = new Set();

document.documentElement.classList.toggle(
  "dark",
  localStorage.getItem("theme") === "dark",
);
$("#theme").onclick = () => {
  const dark = document.documentElement.classList.toggle("dark");
  localStorage.setItem("theme", dark ? "dark" : "light");
};
$("#endpoint").textContent = location.origin + "/api/v1/events";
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
  const row = target.closest("tbody tr");
  if (row && $("template", row)) {
    $("#details article").replaceChildren(
      $("template", row).content.cloneNode(true),
    );
    $("#details").showModal();
  }
  const status = target.closest("[data-filter]");
  if (status) {
    $("#status").value = status.dataset.filter;
    $("#search").value = "";
    filter();
    $(".list").scrollIntoView({ block: "nearest" });
  }
  if (target.closest("[data-sort-lag]")) {
    const jump = target.closest(".stat");
    order = jump || order !== -1 ? -1 : 1;
    $("#direction").textContent = order === -1 ? "↓" : "↑";
    if (jump) {
      $("#search").value = $("#status").value = "";
      $(".list").scrollIntoView({ block: "start" });
    }
    filter();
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
  const status = $("#status")?.value;
  const rows = $$("tbody tr");
  if (order) {
    rows.sort((a, b) => {
      const x = Number(a.dataset.lag),
        y = Number(b.dataset.lag);
      if (x < 0 || y < 0) return y - x;
      return (x - y) * order;
    });
    $("tbody").append(...rows);
  }
  const matches = rows.filter((row) => {
    row.hidden = true;
    return (
      (!status || status === row.dataset.status) &&
      (row.textContent + " " + (row.dataset.info || ""))
        .toLowerCase()
        .includes(query)
    );
  });
  const total = matches.length;
  const pages = Math.ceil(total / perPage);
  page = Math.min(page, Math.max(0, pages - 1));
  const start = page * perPage;
  for (const row of matches.slice(start, start + perPage)) row.hidden = false;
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
  if ($("#status")) $("#status").value = "";
  filter();
};
$("#search").oninput = filter;
if ($("#status")) $("#status").onchange = filter;
if ($("#range"))
  $("#range").onchange = () =>
    (location.search = "?range=" + $("#range").value);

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
  $("#live span").textContent = error ? "Offline" : live ? "Live" : "Paused";
  $("#live").title = live
    ? "Pause automatic refresh"
    : "Refresh every 10 seconds";
  $("#live").classList.toggle("error", error);
  $("#live").setAttribute("aria-pressed", String(live));
}
async function refresh() {
  if (busy) return;
  busy = true;
  $("#refresh").classList.add("busy");
  try {
    const response = await fetch(location.href, {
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
      $("tbody").replaceWith($("tbody", next));
      chart();
      showRows();
    }
    indicate();
  } catch {
    indicate(true);
  } finally {
    busy = false;
    $("#refresh").classList.remove("busy");
  }
}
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
chart();
showRows();
