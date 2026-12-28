// The site's small text files. site.mjs puts them in the page, which saves a request
// for each: GitHub Pages limits how many a network may make. preview.mjs doesn't, and
// there they are fetched.
const inPage = globalThis.document?.getElementById("files");
const files = inPage ? JSON.parse(inPage.textContent) : {};

export async function text(name) {
  if (name in files) return files[name];
  const res = await fetch(name);
  if (!res.ok) throw new Error(`${name}: ${res.status} ${res.statusText}`);
  return (files[name] = await res.text());
}
