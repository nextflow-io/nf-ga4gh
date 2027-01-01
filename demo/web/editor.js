// A small editor for the examples' code: a text field over the same text in colour
// (code.js), with line numbers. CodeMirror would do more, but it is 100 KB, and has
// neither Nextflow's language nor WDL.
import { highlight } from "./code.js";

const edits = `<button class="code-edit" type="button" disabled><svg class="icon" aria-hidden="true"><use href="icons.svg#pencil"/></svg><span>Edit</span></button>`;
const button = (icon, label) => `<button class="icon-button" type="button" aria-label="${label}" title="${label}" hidden><svg class="icon" aria-hidden="true"><use href="icons.svg#${icon}"/></svg></button>`;

// `changed` is called with each edit. `text` is what the file has.
export function editor(file, changed) {
  const box = document.createElement("div");
  box.className = "code";
  box.innerHTML = `<pre class="code-lines" aria-hidden="true"></pre>
    <div class="code-text"><pre aria-hidden="true"><code>Loading…</code></pre>
      <textarea aria-label="The code of ${file}" spellcheck="false" autocapitalize="off" autocomplete="off" autocorrect="off" wrap="off" disabled></textarea></div>`;
  const tools = document.createElement("div");
  tools.className = "code-tools";
  tools.innerHTML = edits + button("refresh", "Put the first version back") + button("copy", "Copy the code");
  const [numbers, code] = [box.querySelector(".code-lines"), box.querySelector("code")];
  const area = box.querySelector("textarea"), [edit, reset, copy] = tools.querySelectorAll("button");
  let original; // the page's
  const draw = () => {
    code.innerHTML = `${highlight(area.value, file)}\n`; // so that an empty last line has its height
    numbers.textContent = area.value.split("\n").map((_, i) => i + 1).join("\n");
    reset.hidden = original === undefined || area.value === original;
    edit.classList.toggle("edited", !reset.hidden);
    edit.lastChild.textContent = reset.hidden ? "Edit" : "Edited";
    edit.title = `Edit ${file} here, then run it`;
  };
  const show = (text) => {
    area.value = text.replace(/\n$/, "");
    area.disabled = edit.disabled = false;
    copy.hidden = !navigator.clipboard;
    draw();
  };
  edit.onclick = () => area.focus();
  area.oninput = () => {
    draw();
    changed();
  };
  // a new line starts under the one before it
  area.onkeydown = (e) => {
    if (e.key !== "Enter" || e.isComposing || e.shiftKey || e.ctrlKey || e.metaKey || e.altKey) return;
    const [indent] = /^[ \t]*/.exec(area.value.slice(area.value.lastIndexOf("\n", area.selectionStart - 1) + 1, area.selectionStart));
    // it is the one way that keeps the browser's undo
    if (indent && document.execCommand("insertText", false, `\n${indent}`)) e.preventDefault();
  };
  reset.onclick = () => {
    show(original);
    changed();
    area.focus({ preventScroll: true }); // the button has gone
  };
  copy.onclick = async () => {
    const say = (icon, label) => {
      copy.querySelector("use").setAttribute("href", `icons.svg#${icon}`);
      copy.title = copy.ariaLabel = label;
    };
    try {
      await navigator.clipboard.writeText(api.text);
      say("check", "Copied");
    } catch { // as in a frame that isn't allowed the clipboard
      say("x", "This browser would not let the page copy it");
    }
    setTimeout(say, 1500, "copy", "Copy the code");
  };
  const api = {
    box, tools,
    get ready() { return !area.disabled; },
    get text() { return `${area.value}\n`; },
    set text(text) { if (text !== api.text || area.disabled) show(text); },
    first(text) {
      original = text.replace(/\n$/, "");
      if (area.disabled) show(text);
    },
    failed() { code.textContent = "The code could not be loaded. Reload the page to try again."; },
  };
  return api;
}
