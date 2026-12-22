const $ = (id) => document.getElementById(id);
const theme = document.documentElement.classList;
theme.toggle("dark", localStorage.getItem("theme") === "dark");
$("theme").onclick = () =>
  localStorage.setItem("theme", theme.toggle("dark") ? "dark" : "light");
$("refresh").onclick = () => location.reload();
const dialog = $("confirm-cleanup");
const count = (n) => n.toLocaleString("en-US");
const days = (n) => n + (n === 1 ? " day" : " days");
function age(ms) {
  const s = Math.max(0, Math.floor(ms / 1000));
  if (s < 60) return s + "s";
  const m = Math.floor(s / 60),
    h = Math.floor(m / 60),
    d = Math.floor(h / 24);
  return d
    ? d + "d " + (h % 24) + "h"
    : h
      ? h + "h " + (m % 60) + "m"
      : m + "m " + (s % 60) + "s";
}
function bytes(n) {
  const i = Math.min(5, Math.floor(Math.log10(Math.max(n, 1)) / 3));
  return (
    Number((n / 1000 ** i).toPrecision(3)) +
    " " +
    ["B", "kB", "MB", "GB", "TB", "PB"][i]
  );
}
async function api(path = "", body) {
  const response = await fetch("./api/v1/storage" + path, {
    cache: "no-store",
    ...(body !== undefined
      ? {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        }
      : {}),
  });
  if (response.status === 507)
    throw Error(
      "Protected state cannot fit. Increase the storage cap and try again.",
    );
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
  const ratio = data.allocated_bytes / data.cap_bytes;
  const memory = data.engine === "DataFusion";
  $("db-engine").textContent = memory ? "Arrow · DataFusion" : data.engine;
  $("reuse-note").hidden = memory;
  const protectedState = memory && data.protected_state_bytes != null;
  $("saved-label").textContent = protectedState ? "Protected state" : memory ? "Arrow batches" : "Saved state";
  $("allocated").textContent = bytes(data.allocated_bytes);
  $("budget").textContent = "of " + bytes(data.cap_bytes) + " cap";
  $("percentage").textContent = (ratio * 100).toFixed(1) + "%";
  $("used").style.width = Math.min(100, ratio * 100) + "%";
  $("used").classList.toggle("over", ratio >= 1);
  $("reports").textContent = count(data.reports);
  $("stored").textContent = bytes(data.stored_body_bytes);
  if (memory) {
    $("report-size").textContent = "Report data";
    $("report-size").title = "Arrow rows excluding shared batch offsets";
    $("saved").textContent = protectedState ? bytes(data.protected_state_bytes) : count(data.arrow_batches);
    $("compression-summary").textContent = demo
      ? "In-memory demo · resets on restart"
      : "In memory · reports and positions reset on restart";
    $("batch-summary").textContent = protectedState
      ? "Protected state has a separate " + bytes(data.cap_bytes) + " logical budget. " + count(data.arrow_batches) + " Arrow batches. Actual RAM includes retry lookups and query overhead."
      : "The cap covers Arrow report data. Reader state, retry lookups and SQL queries use additional RAM.";
    $("allocation-note").textContent =
      "At capacity, the oldest batches roll off first. Current reader positions are preserved.";
  } else {
    const before = data.body_bytes;
    const after = data.stored_body_bytes;
    const change = before
      ? Math.round((100 * Math.abs(before - after)) / before)
      : 0;
    const delta = change
      ? " · " + change + (after < before ? "% smaller" : "% larger")
      : "";
    $("compression-summary").textContent = data.batches
      ? "Report bodies " + bytes(before) + " → " + bytes(after) + delta
      : "Report bodies are uncompressed";
    $("batch-summary").textContent = data.batches
      ? count(data.archived_reports) +
        " reports in " +
        count(data.batches) +
        (data.batches === 1 ? " Zstd batch" : " Zstd batches") +
        " · " +
        count(data.reports - data.archived_reports) +
        " uncompressed"
      : "Lakecursor compresses groups of 100 once 100 newer reports arrive.";
    $("saved").textContent = bytes(data.state_bytes);
    $("allocation-note").textContent =
      (data.engine === "SQLite"
        ? "SQLite file. "
        : "Lakecursor tables and indexes. ") +
      "At capacity, the oldest reports roll off first. Current reader positions are preserved.";
  }
  const byView = data.policy.eviction_policy === "UI_BEHAVIOR";
  if (byView) {
    $("allocation-note").textContent =
      (memory
        ? ""
        : data.engine === "SQLite"
          ? "SQLite file. "
          : "Lakecursor tables and indexes. ") +
      "At capacity, Lakecursor clears history from never-viewed tables first, then the least recently viewed. It removes each table’s oldest reports first.";
  }
  $("days").textContent = days(data.policy.days) + " default";
  $("window").textContent = data.oldest_ms
    ? age(data.as_of_ms - data.oldest_ms)
    : "No reports";
  $("ago").textContent = data.oldest_ms ? "back" : "";
  $("oldest").textContent = data.oldest_ms
    ? "Oldest report received " +
      new Date(data.oldest_ms).toLocaleString() +
      "."
    : "History appears when readers start reporting.";
  $("browse-history").hidden = !data.oldest_ms;
  $("evictions").textContent = data.rolled_reports
    ? count(data.rolled_reports) + " reports evicted at capacity"
    : "No capacity evictions";
  $("rollover").textContent = data.last_roll_ms
    ? "Last eviction · " +
      (data.last_roll_count
        ? count(data.last_roll_count) + " reports · "
        : "") +
      new Date(data.last_roll_ms).toLocaleString()
    : "Age limits are checked hourly.";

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
      t.oldest_ms ? new Date(t.oldest_ms).toLocaleString() : "—",
      ...(byView
        ? [
            t.last_viewed_ms
              ? new Date(t.last_viewed_ms).toLocaleString()
              : "Never",
          ]
        : []),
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
      ($("reuse-note").hidden ? " of Arrow rows" : " before compression");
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
