// Back and Next around a walkthrough's steps. The steps are radio buttons, which work without scripts.
for (const steps of document.querySelectorAll(".steps")) {
  const radios = [...steps.querySelectorAll("input")];
  const to = (by) => radios[radios.findIndex((radio) => radio.checked) + by];
  const mover = (text, by) => {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = text;
    button.addEventListener("click", () => {
      const radio = to(by);
      if (radio) radio.checked = true;
      update();
    });
    return button;
  };
  const [back, next] = [mover("Back", -1), mover("Next", 1)];
  // Not `disabled`, which would take the focus away from the button that was just pressed.
  const update = () => {
    back.setAttribute("aria-disabled", String(!to(-1)));
    next.setAttribute("aria-disabled", String(!to(1)));
  };
  steps.addEventListener("change", update);
  steps.prepend(back);
  steps.append(next);
  update();
}
