// A copy button on each snippet. It needs scripts to work, so a script adds it.
for (const pre of document.querySelectorAll(".snippet pre")) {
  const button = document.createElement("button");
  button.type = "button";
  button.textContent = "Copy";
  button.addEventListener("click", async () => {
    const copied = await navigator.clipboard.writeText(pre.textContent).then(() => true, () => false);
    button.textContent = copied ? "Copied" : "Failed";
    setTimeout(() => (button.textContent = "Copy"), 1500);
  });
  pre.after(button);
}
