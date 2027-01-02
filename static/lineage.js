import { RevisionGraph } from "./lineage-graph.mjs";
import { GraphPoller } from "./lineage-poller.mjs";
import { fmt } from "./lineage-view.mjs";
import {
  datasetIndex,
  fetchGraph,
  graphKey,
  PartitionUnavailable,
} from "./lineage-source.mjs";
// The graph is a local view of reported pointers. Edits never send ingestion events.
const $ = (selector) => document.querySelector(selector);
const board = $("#canvas");
if (board) start();

function start() {
  const picker = $("#dataset"),
    windowSize = $("#window-size"),
    stream = $("#stream");
  let data = null,
    revisionKey;
  const url = new URL(location.href);
  let requestedRef = url.searchParams.get("ref");
  const partition = $("#partition");
  const tail = $("#tail");
  if (
    [...tail.options].some(
      (option) => option.value === url.searchParams.get("tail"),
    )
  )
    tail.value = url.searchParams.get("tail");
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
  const queues = new Option("Topic", "queues");
  function setMode(historyMode = false) {
    const previous = windowSize.value;
    queues.remove();
    if (cluster()) windowSize.prepend(queues);
    for (const option of windowSize.options)
      if (option !== queues)
        option.textContent =
          (cluster() ? "History · " : "Last ") + option.value;
    windowSize.value =
      cluster() && !historyMode
        ? "queues"
        : previous === "queues"
          ? "100"
          : previous;
    windowSize.setAttribute(
      "aria-label",
      cluster() ? "Kafka view" : "Revision window",
    );
  }
  setMode(
    url.searchParams.get("view") === "history" ||
      url.searchParams.has("partition"),
  );
  const view = new RevisionGraph(board, (key) => {
    if (windowSize.value === "500") return false;
    windowSize.value = "500";
    updateUrl();
    reset(key);
    return true;
  });
  const poller = new GraphPoller({
    canRefresh: () =>
      picker.value &&
      !document.hidden &&
      !view.interactions.drag &&
      !document.querySelector("dialog[open]"),
    fetch: (signal) =>
      fetchGraph(
        {
          dataset: picker.value,
          cluster: cluster(),
          summary: windowSize.value === "queues",
          partition:
            windowSize.value === "queues"
              ? null
              : partition.value || url.searchParams.get("partition"),
          limit: windowSize.value === "queues" ? 1 : windowSize.value,
        },
        data,
        signal,
      ),
    apply,
    fail,
  });
  function status(error) {
    const label = $("#as-of");
    label.classList.toggle("is-live", poller.live && !error);
    label.textContent =
      error ||
      (poller.live ? "Live" : "Static") + " · " + fmt(data.as_of_ms) + " UTC";
  }
  function updateUrl() {
    url.searchParams.set("dataset", picker.value);
    if (windowSize.value === "queues") url.searchParams.delete("limit");
    else url.searchParams.set("limit", windowSize.value);
    if (cluster() && windowSize.value !== "queues")
      url.searchParams.set("view", "history");
    else url.searchParams.delete("view");
    if (cluster()) url.searchParams.set("cluster", cluster());
    else url.searchParams.delete("cluster");
    if (cluster() && partition.value)
      url.searchParams.set("partition", partition.value);
    else url.searchParams.delete("partition");
    if (cluster() && windowSize.value === "queues" && tail.value !== "0")
      url.searchParams.set("tail", tail.value);
    else url.searchParams.delete("tail");
    url.searchParams.delete("ref");
    history.replaceState(null, "", url);
  }
  let refreshedAt = performance.now();
  function reset(client = "") {
    data = null;
    revisionKey = null;
    view.reset(client);
    if (!picker.value) {
      poller.cancel();
      view.message.textContent =
        "Dataset unavailable. Select a dataset and cluster.";
      return;
    }
    poller.load(true);
  }
  function apply(snapshot) {
    if (view.interactions.drag) return;
    if (snapshot.format === "Kafka" && windowSize.value !== "queues") {
      const ids = snapshot.partition_ids.map(String);
      if (partition.dataset.ids !== ids.join(",") || !data) {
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
      view.build(data, {
        live: poller.live,
        ref: requestedRef,
        queues: windowSize.value === "queues",
      });
      requestedRef = null;
      revisionKey = key;
      // The dataset list is a separate, much heavier HTML response.
      if (!topic() || performance.now() - refreshedAt >= 10000) {
        refreshedAt = performance.now();
        document.dispatchEvent(new Event("lineage-updated"));
      }
    }
    status();
  }
  function fail(error) {
    if (
      error instanceof PartitionUnavailable &&
      (partition.value || url.searchParams.has("partition"))
    ) {
      partition.value = "";
      updateUrl();
      reset(view.selection.state.client);
      return;
    }
    status("Refresh failed");
    if (!data) {
      view.message.hidden = false;
      view.message.textContent = "Could not load revisions.";
    }
    console.error(error);
  }
  function toggle(on, refresh = true) {
    poller.setLive(on);
    stream.setAttribute("aria-pressed", String(on));
    stream.querySelector("span").textContent = on ? "Pause" : "Go live";
    stream
      .querySelector("path")
      .setAttribute("d", on ? "M6 4h4v16H6ZM14 4h4v16h-4Z" : "M6 4v16l14-8Z");
    if (data) status();
    if (!refresh) return;
    if (on) {
      if (view.graph) view.selection.update(view.graph, { type: "resume" });
      if (picker.value) poller.load();
    } else {
      view.camera.cancel();
      if (!data && picker.value) poller.load();
    }
  }
  stream.onclick = () => toggle(!poller.live);
  $("#refresh").onclick = () => {
    if (picker.value) poller.load();
    document.dispatchEvent(new Event("lineage-updated"));
  };
  picker.onchange = () => {
    window.recordDatasetView(picker.value);
    partition.value = "";
    requestedRef = cluster() ? null : requestedRef;
    setMode();
    toggle(!!cluster(), false);
    updateUrl();
    reset();
  };
  tail.onchange = () => {
    updateUrl();
    if (view.graph?.queue) view.buildQueues(data);
  };
  partition.onchange = () => {
    updateUrl();
    reset(view.selection.state.client);
  };
  windowSize.onchange = () => {
    if (windowSize.value === "queues") partition.value = "";
    updateUrl();
    reset(topic() ? view.selection.state.client : "");
  };
  document.addEventListener("click", (e) => {
    const button = e.target.closest(".open-lineage");
    if (!button) return;
    const name = button.dataset.dataset,
      ref = button.dataset.ref;
    $("#lineage").scrollIntoView({ block: "start" });
    if (name === data?.dataset && button.dataset.cluster === cluster()) {
      if (topic()) {
        view.action("recent");
        toggle(true);
        return;
      }
      const pointer = data.references.find((r) => r.name === ref);
      if (pointer && view.graph.positions.has(pointer.head)) {
        view.select(pointer.head);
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
  if (cluster()) toggle(true, false);
  reset();
}
