// The contents beside a page: marks the section being read, and closes the narrow window's list when a link in it is followed.
const contents = document.getElementById("contents");
contents.addEventListener("click", (event) => event.target.closest("a") && contents.hidePopover());

/** A section is being read while it crosses a line near the top of the window. */
const reading = new IntersectionObserver(
  (entries) => {
    for (const { target, isIntersecting } of entries) {
      if (!isIntersecting) continue;
      contents.querySelector('[aria-current="true"]')?.removeAttribute("aria-current");
      contents.querySelector(`[href="#${target.firstElementChild.id}"]`).setAttribute("aria-current", "true");
    }
  },
  { rootMargin: "-15% 0px -85% 0px" },
);
for (const section of document.querySelectorAll("main section")) reading.observe(section);
