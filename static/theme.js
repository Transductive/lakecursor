// Resolve the scheme before the first paint, including on prefixed deployments.
(() => {
  const root = document.documentElement;
  const system = matchMedia("(prefers-color-scheme: dark)");
  let choice;
  try {
    choice = localStorage.getItem("theme");
  } catch {
    // Storage can be disabled in an embedded dashboard.
  }
  function apply() {
    const dark = choice === "dark" || (choice !== "light" && system.matches);
    root.classList.toggle("dark", dark);
    const button = document.getElementById("theme");
    if (!button) return;
    button.title = dark ? "Use light theme" : "Use dark theme";
    button.setAttribute("aria-label", button.title);
    button.querySelector("use").setAttribute("href", dark ? "#i-sun" : "#i-moon");
    document.dispatchEvent(new Event("themechange"));
  }
  apply();
  system.addEventListener("change", apply);
  document.addEventListener("DOMContentLoaded", () => {
    apply();
    document.getElementById("theme").onclick = () => {
      choice = root.classList.contains("dark") ? "light" : "dark";
      apply();
      try {
        localStorage.setItem("theme", choice);
      } catch {
        // Keep the selection for this page.
      }
    };
  });
})();
