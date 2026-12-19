const graph = document.getElementById("graph");
if (graph) {
  const nodes = [...graph.querySelectorAll("[data-node]")];
  const advance = document.getElementById("advance");
  const explanations = [
    "Both positions are at 41. Two appends add 20 MB across three snapshots.",
    "Snapshot 42 is complete. The next commit rewrites existing files.",
    "The rewrite adds no logical bytes. One 8 MB append remains.",
    "Caught up. A restart from checkpoint 41 would still cover 20 MB."
  ];
  let current = 1;
  function show(index) {
    current = index;
    graph.style.setProperty("--i", current);
    nodes.forEach((node, i) => node.setAttribute("aria-pressed", i === current));
    document.getElementById("lag").textContent = ["20 MB", "8 MB", "8 MB", "0 B"][index];
    document.getElementById("explain").textContent = explanations[index];
    advance.textContent = index === 3 ? "Start over ↺" : "Next snapshot →";
  }
  nodes.forEach((node, index) => node.addEventListener("click", () => show(index)));
  advance.addEventListener("click", () => show((current + 1) % nodes.length));
  show(current);
}

for (const code of document.querySelectorAll("pre > code")) {
  const copy = document.createElement("button");
  copy.className = "copy";
  copy.textContent = "Copy";
  copy.setAttribute("aria-label", "Copy code");
  copy.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(code.textContent.trim());
      copy.textContent = "Copied";
    } catch {
      const range = document.createRange();
      range.selectNodeContents(code);
      window.getSelection().removeAllRanges();
      window.getSelection().addRange(range);
      copy.textContent = "Selected";
    }
    setTimeout(() => { copy.textContent = "Copy"; }, 1800);
  });
  const label = code.closest(".sample")?.querySelector(".label");
  if (label) label.append(copy);
  else code.before(copy);
}
