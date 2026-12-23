// A copy button on each box of code. It needs scripts to work, so a script adds it.
for (const box of document.querySelectorAll(".snippet")) {
  const button = document.createElement("button");
  button.type = "button";
  button.textContent = "Copy";
  button.addEventListener("click", async () => {
    const copied = await navigator.clipboard.writeText(box.querySelector("pre").textContent).then(() => true, () => false);
    button.textContent = copied ? "Copied" : "Failed";
    setTimeout(() => (button.textContent = "Copy"), 1500);
  });
  box.querySelector(".bar").append(button);
}
