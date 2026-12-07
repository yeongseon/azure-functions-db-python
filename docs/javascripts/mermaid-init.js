(function () {
  if (typeof mermaid === "undefined") return;

  let rendering = false;
  let pending = false;

  const renderMermaid = async function () {
    pending = true;
    if (rendering) return;
    rendering = true;

    try {
      // Serialize palette changes so an older SVG cannot replace a newer theme.
      while (pending) {
        pending = false;
        const nodes = Array.from(document.querySelectorAll(".mermaid"));
        if (nodes.length === 0) continue;

        mermaid.initialize({
          startOnLoad: false,
          theme: document.body.dataset.mdColorScheme === "slate" ? "dark" : "default",
        });
        for (const node of nodes) {
          // Mermaid replaces the source with SVG; retain text for palette rerenders.
          if (node.dataset.mermaidSource === undefined) {
            node.dataset.mermaidSource = node.textContent;
          }
          node.textContent = node.dataset.mermaidSource;
          node.removeAttribute("data-processed");
        }
        await mermaid.run({ nodes });
        for (const node of nodes) {
          const svg = node.querySelector('svg[aria-roledescription="sequence"]');
          if (svg) {
            svg.setAttribute("width", svg.viewBox.baseVal.width);
            svg.style.maxWidth = "none";
            node.tabIndex = 0;
            node.setAttribute("role", "region");
            node.setAttribute("aria-label", "Sequence diagram; scroll horizontally to read all participants");
          }
        }
      }
    } finally {
      rendering = false;
    }
  };

  new MutationObserver(renderMermaid).observe(document.body, {
    attributes: true,
    attributeFilter: ["data-md-color-scheme"],
  });

  if (typeof document$ !== "undefined") {
    document$.subscribe(renderMermaid);
  } else if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", renderMermaid);
  } else {
    renderMermaid();
  }
})();
