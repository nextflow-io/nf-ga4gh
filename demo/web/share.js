// The page's setup in a link: `?tab=k9s&theme=dark&run=web.yaml`. A link's values are
// for the visit it opens, and are not remembered; the page's own settings are, as before.
const query = () => new URLSearchParams(location.search);

// What the link that opened the page says about a setting, or null if it doesn't, or
// if that is not one of the values (or not in the range [least, most]) it can have
export function linked(name, values) {
  const value = query().get(name);
  if (value === null) return null;
  if (typeof values[0] === "number") return value.trim() !== "" && Number(value) >= values[0] && Number(value) <= values[1] ? Number(value) : null;
  return values.includes(value) ? value : null;
}

// Once a setting is changed on the page, the address no longer decides it
export function unlink(name) {
  const left = query();
  if (!left.has(name)) return;
  left.delete(name);
  history.replaceState(history.state, "", location.pathname + (left.size ? `?${left}` : "") + location.hash);
}

// The dialog that makes the link. `setup` gives the settings that aren't as they are at
// first, as { name: value }, with null for those to leave out; `examples` is a list of
// [file, name], as a link can only run what is among the examples.
export function setUpShare(dialog, { setup, examples }) {
  const $ = (s) => dialog.querySelector(s), field = $("input"), run = $("select"), copy = $("[data-do=copy]"), send = $("[data-do=send]");
  for (const [file, name] of examples) run.append(new Option(name, file));
  const show = () => {
    const values = Object.entries({ ...setup(), run: run.value || null }).filter(([, value]) => value !== null);
    field.value = location.origin + location.pathname + (values.length ? `?${new URLSearchParams(values)}` : "");
    said("Copy the link");
  };
  const said = (text) => { copy.querySelector("span").textContent = text; };
  run.onchange = show;
  field.onfocus = () => field.select();
  copy.onclick = async () => {
    try {
      await navigator.clipboard.writeText(field.value);
      said("Copied");
    } catch { // not allowed: it is selected, for Ctrl-C
      field.focus();
      said("Select it and copy");
    }
  };
  send.hidden = !navigator.share; // a phone's own ways to send it
  send.onclick = () => navigator.share({ title: document.title, url: field.value }).catch(() => {});
  dialog.addEventListener("click", (e) => { if (e.target === dialog) dialog.close(); }); // outside of it
  return () => { show(); dialog.showModal(); };
}
