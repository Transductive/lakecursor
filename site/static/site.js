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
  code.before(copy);
}

// Keep the search index in the generated HTML so nested and offline links work.
const search = document.getElementById("search");
const openSearch = document.getElementById("search-open");
if (search?.showModal && openSearch) {
  const input = search.querySelector("input");
  const items = [...search.querySelectorAll("a")].map(link => ({
    link,
    text: [link.firstChild.textContent, link.lastChild.textContent, link.dataset.terms]
      .join(" ").toLowerCase()
  }));
  const results = search.querySelector(".results");
  function filter() {
    const terms = input.value.toLowerCase().split(/\s+/).filter(Boolean);
    let count = 0;
    for (const { link, text } of items) {
      link.hidden = terms.length ? !terms.every(t => text.includes(t)) : link.hasAttribute("data-section");
      if (!link.hidden) count++;
    }
    document.getElementById("no-results").hidden = count > 0;
    results.scrollTop = 0;
  }
  function open() {
    input.value = "";
    filter();
    search.showModal();
    input.focus();
  }
  openSearch.hidden = false;
  openSearch.addEventListener("click", open);
  input.addEventListener("input", filter);
  results.addEventListener("click", event => {
    if (event.target.closest("a")) search.close();
  });
  document.addEventListener("keydown", event => {
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
      event.preventDefault();
      open();
    }
  });
  search.addEventListener("keydown", event => {
    const links = [...results.querySelectorAll("a:not([hidden])")];
    if (event.key === "Enter" && event.target === input) {
      event.preventDefault();
      links[0]?.click();
    }
    if (event.key === "ArrowDown" || event.key === "ArrowUp") {
      event.preventDefault();
      const next = links.indexOf(event.target) + (event.key === "ArrowDown" ? 1 : -1);
      (links[next] || input).focus();
    }
  });
}
