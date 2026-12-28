const root = document.documentElement;
root.classList.toggle("dark", localStorage.getItem("theme") === "dark");
document.querySelector("#theme").onclick = () =>
  localStorage.setItem(
    "theme",
    root.classList.toggle("dark") ? "dark" : "light",
  );
document.querySelector("#refresh").onclick = () => location.reload();
const live = document.querySelector("#topic-live");
let timer;
if (live) {
  let refreshing = false;
  const update = async () => {
    if (document.hidden || refreshing) return;
    refreshing = true;
    try {
      const response = await fetch(location.href, { cache: "no-store" });
      if (!response.ok) return;
      const next = new DOMParser().parseFromString(
        await response.text(),
        "text/html",
      );
      const open = new Set(
        [
          ...document.querySelectorAll(
            ".correlation-row[open] .snapshot-card code",
          ),
        ].map((node) => node.textContent),
      );
      const panel = next.querySelector(".correlation-panel");
      if (!panel) return;
      for (const row of panel.querySelectorAll(".correlation-row"))
        row.open = open.has(
          row.querySelector(".snapshot-card code").textContent,
        );
      document.querySelector(".correlation-panel").replaceWith(panel);
      const topology = next.querySelector(".topic-topology");
      if (topology)
        document.querySelector(".topic-topology").replaceWith(topology);
      const facts = next.querySelector(".topic-facts");
      if (facts) document.querySelector(".topic-facts").replaceWith(facts);
      const summary = next.querySelector(".topic-panel .topic-sub");
      if (summary)
        document.querySelector(".topic-panel .topic-sub").replaceWith(summary);
    } catch {
      /* Keep the last observed positions visible. */
    } finally {
      refreshing = false;
    }
  };
  live.onclick = () => {
    if (timer) {
      clearInterval(timer);
      timer = undefined;
    } else {
      timer = setInterval(update, 5000);
      update();
    }
    live.setAttribute("aria-pressed", String(Boolean(timer)));
    live.lastElementChild.textContent = timer ? "Pause live" : "Go live";
  };
  const node = document.querySelector("[data-table][data-topic]");
  if (document.body.hasAttribute("data-ui-behavior") && node)
    for (const dataset of [node.dataset.table, node.dataset.topic]) {
      fetch("./api/v1/storage/view", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ dataset }),
        keepalive: true,
      }).catch(() => {});
    }
}
