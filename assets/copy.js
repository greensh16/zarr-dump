if (navigator.clipboard) {
  document.querySelectorAll("pre[data-copy]").forEach((pre) => {
    const code = pre.querySelector("code");
    const block = document.createElement("div");
    const button = document.createElement("button");
    let reset;

    block.className = "code-block";
    button.type = "button";
    button.className = "copy";
    button.textContent = "Copy";
    button.setAttribute("aria-live", "polite");
    button.addEventListener("click", async () => {
      clearTimeout(reset);
      try {
        await navigator.clipboard.writeText(code.textContent);
        button.textContent = "Copied";
      } catch {
        button.textContent = "Copy unavailable";
      }
      reset = setTimeout(() => { button.textContent = "Copy"; }, 2200);
    });

    pre.before(block);
    block.append(pre, button);
  });
}
