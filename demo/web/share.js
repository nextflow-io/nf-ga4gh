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

// The link itself. `setup` has the settings that aren't as they are at first, as
// { name: value }, with null for those to leave out.
export function linkTo(setup) {
  const values = Object.entries(setup).filter(([, value]) => value !== null);
  return location.origin + location.pathname + (values.length ? `?${new URLSearchParams(values)}` : "");
}
export async function copyLink(setup, said) {
  const link = linkTo(setup);
  try {
    await navigator.clipboard.writeText(link);
    said("Link to this view copied");
  } catch { // not allowed: it is shown, to be copied by hand
    prompt("A link to this view:", link);
  }
}
