(function () {
  if (typeof mermaid === "undefined") return;

  mermaid.initialize({
    startOnLoad: false,
    theme: "base",
    themeVariables: { lineColor: "#888888" },
  });

  var renderMermaid = function () {
    mermaid.run({ querySelector: ".mermaid" });
  };

  if (typeof document$ !== "undefined") {
    document$.subscribe(renderMermaid);
  } else {
    document.addEventListener("DOMContentLoaded", renderMermaid);
  }
})();
