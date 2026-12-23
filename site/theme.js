// The toggle between light and dark: the system's setting until a person picks, then their pick on every page and visit.
// It runs before a page is drawn, so none shows the other mode first. Without scripts there is no button.
const system = matchMedia("(prefers-color-scheme: dark)");
const isDark = () => (localStorage.theme ?? (system.matches ? "dark" : "light")) === "dark";

function show() {
  document.documentElement.style.colorScheme = localStorage.theme ?? "";
  document.querySelector("theme-toggle button")?.setAttribute("aria-pressed", isDark());
}

customElements.define("theme-toggle", class extends HTMLElement {
  connectedCallback() {
    this.innerHTML = `<button type="button" aria-label="Dark mode" title="Dark mode"><svg viewBox="0 0 16 16" aria-hidden="true"><circle cx="8" cy="8" r="6.25"/><path d="M8 1.75a6.25 6.25 0 0 1 0 12.5z"/></svg></button>`;
    this.firstChild.addEventListener("click", () => {
      localStorage.theme = isDark() ? "light" : "dark";
      show();
    });
    show();
  }
});

show();
system.addEventListener("change", show);
addEventListener("pageshow", show); // The Back button can bring a page back as it was before the pick.
