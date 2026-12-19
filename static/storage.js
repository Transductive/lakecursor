const $ = (id) => document.getElementById(id);
const theme = document.documentElement.classList;
theme.toggle("dark", localStorage.getItem("theme") === "dark");
$("theme").onclick = () =>
  localStorage.setItem("theme", theme.toggle("dark") ? "dark" : "light");
$("refresh").onclick = () => location.reload();
const dialog = $("confirm-cleanup");
const count = (n) => n.toLocaleString("en-US");
const days = (n) => n + (n === 1 ? " day" : " days");
function bytes(n) {
  const i = Math.min(5, Math.floor(Math.log10(Math.max(n, 1)) / 3));
  return (
    Number((n / 1000 ** i).toPrecision(3)) +
    " " +
    ["B", "kB", "MB", "GB", "TB", "PB"][i]
  );
}
async function api(path = "", body) {
  const response = await fetch("/api/v1/storage" + path, {
    cache: "no-store",
    ...(body !== undefined
      ? {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        }
      : {}),
  });
  if (!response.ok)
    throw Error(
      response.status === 409
        ? "Preview expired. Review the selection again."
        : "Storage request failed. Refresh to verify the current totals.",
    );
  return response.json();
}
const table = $("table-scope"),
  reader = $("consumer-scope");
function options(select, label, items) {
  const previous = select.value;
  select.replaceChildren(
    new Option(label, ""),
    ...items.map((s) => new Option(s, s)),
  );
  if (items.includes(previous)) select.value = previous;
}
async function load() {
  const data = await api();
  const demo = $("storage").hasAttribute("data-demo");
  const ratio = data.allocated_bytes / (data.policy.budget_mb * 1e6);
  $("db-engine").textContent = data.engine + (demo ? " · In memory" : "");
  $("allocated").textContent = bytes(data.allocated_bytes);
  $("budget").textContent =
    "of " + bytes(data.policy.budget_mb * 1e6) + " budget";
  $("percentage").textContent = (ratio * 100).toFixed(1) + "%";
  $("used").style.width = Math.min(100, ratio * 100) + "%";
  $("used").classList.toggle("over", ratio >= 1);
  $("reports").textContent = count(data.reports);
  $("raw").textContent = bytes(data.report_bytes);
  $("saved").textContent = bytes(data.state_bytes);
  $("allocation-note").textContent =
    (demo
      ? "Temporary demo database. "
      : data.engine === "SQLite"
        ? "SQLite file including reusable pages. "
        : "Lakewatch tables and indexes only. ") +
    "The budget is a guide. Ingestion continues above it.";
  $("days").textContent = days(data.policy.days);
  $("oldest").textContent = data.oldest_ms
    ? "Oldest report received " + new Date(data.oldest_ms).toLocaleString()
    : "No reports stored";
  options(
    table,
    "All tables",
    data.tables.map((t) => t.name),
  );
  function readers() {
    const names = data.tables
      .filter((t) => !table.value || t.name === table.value)
      .flatMap((t) => Object.keys(t.consumers));
    options(reader, "All consumers", [...new Set(names)].sort());
  }
  table.onchange = readers;
  readers();
  $("rule-rows").replaceChildren();
  for (const t of data.tables.sort((a, b) => b.report_bytes - a.report_bytes)) {
    const row = $("rule-rows").insertRow();
    const consumers = Object.entries(t.consumers).map(
      ([name, n]) => name + " · " + days(n),
    );
    for (const cell of [
      t.name,
      bytes(t.report_bytes),
      count(t.reports),
      count(t.revisions),
      days(t.days),
      consumers.join("  /  ") || "—",
    ])
      row.insertCell().textContent = cell;
  }
  $("empty-rules").hidden = !!data.tables.length;
  $("storage-status").hidden = true;
  $("storage-body").hidden = false;
}
let token;
const statusLine = $("cleanup-status");
$("scope").onchange = () => (statusLine.textContent = "");
$("scope").onsubmit = async (e) => {
  e.preventDefault();
  const filter = {
    dataset: table.value,
    consumer: reader.value,
    category: $("report-kind").value,
    older_than_days: Number($("age-scope").value),
  };
  const selection = [...$("scope").querySelectorAll("select")]
    .map((s) => s.selectedOptions[0].textContent)
    .join(" · ");
  $("preview").disabled = true;
  statusLine.textContent = "Counting reports…";
  try {
    const result = await api("/preview", filter);
    if (!result.reports) {
      statusLine.textContent = "No reports match this selection.";
      return;
    }
    token = result.token;
    $("selection").textContent = selection;
    $("impact").textContent =
      count(result.reports) +
      " raw reports · " +
      bytes(result.bytes) +
      " of report data";
    statusLine.textContent = "";
    dialog.showModal();
  } catch (error) {
    statusLine.textContent = error.message;
  } finally {
    $("preview").disabled = false;
  }
};
$("cancel").onclick = () => dialog.close();
$("clear-reports").onclick = async () => {
  dialog.close();
  $("preview").disabled = true;
  statusLine.textContent = "Clearing selected reports…";
  try {
    const result = await api("/clear", token);
    statusLine.textContent =
      "Cleared " +
      count(result.cleared) +
      " reports. Reader positions preserved.";
    await load();
  } catch (error) {
    statusLine.textContent = error.message;
  } finally {
    $("preview").disabled = false;
  }
};
load().catch((error) => ($("storage-status").textContent = error.message));
