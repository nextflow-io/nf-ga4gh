// The DRS servers that the demo knows: the one source for the DRS objects tab, for which
// servers the machine can reach (main.js) and for the diagram's names (live.js).
//
// The public ones are Gen3's, which let web pages ask for their objects. Others that
// answer (NCBI's, Seven Bridges') don't let pages, or don't list what they have.
import { firstText } from "./example-files.js";

export const LOCAL = "localhost:5000";
export const SERVERS = [
  { host: LOCAL, name: "drs-lite", tab: "This machine" },
  { host: "nci-crdc.datacommons.io", name: "NCI CRDC", tab: "NCI", readBy: "tcga.nf", whole: false, // it is too big to go through page by page
    hint: `The <a href="https://datacommons.cancer.gov/" target="_blank" rel="noopener">US National Cancer Institute's</a> server. The first ones are the open files that <code>tcga.nf</code> reads.` },
  { host: "data.midrc.org", name: "MIDRC", tab: "MIDRC",
    hint: `Medical images, from the <a href="https://www.midrc.org/" target="_blank" rel="noopener">Medical Imaging and Data Resource Center</a>. Anyone can look an object up. The files need an account.` },
  { host: "caninedc.org", name: "Canine Commons", tab: "Canine Commons",
    hint: `Genomes of dogs, from the <a href="https://caninedc.org/" target="_blank" rel="noopener">Canine Data Commons</a>. Workflows here can look an object up, but not read the file: its storage doesn't answer web pages.` },
];
export const serverName = (host = LOCAL) => SERVERS.find((s) => s.host === host)?.name;

// What the machine's network needs to reach them. The page asks each of them itself;
// for one of them it does a little more than pass the request on (hosts.js).
export const routes = () => Object.fromEntries(SERVERS.filter((s) => s.host !== LOCAL)
  .map(({ host }) => [host, `https://${host}`]));

const PAGE = 20;
const FIRST = 6; // rows a source shows before "Show more": enough to see what it has
const size = (n) => (n < 1024 ? `${n} B` : n < 2 ** 20 ? `${(n / 1024).toFixed(1)} KiB` : n < 2 ** 30 ? `${(n / 2 ** 20).toFixed(1)} MiB` : `${(n / 2 ** 30).toFixed(1)} GiB`);
const ask = async (host, path) => {
  const res = await fetch(`https://${host}/ga4gh/drs/v1/objects${path}`, { headers: { accept: "application/json" }, signal: AbortSignal.timeout(20_000) });
  if (!res.ok) throw new Error(`it answered ${res.status}`);
  return res.json();
};

const KEPT = "drsOpen"; // by host: whether it is open, where the visitor has said
const kept = () => {
  try {
    return JSON.parse(localStorage.getItem(KEPT)) ?? {};
  } catch {
    return {};
  }
};

// `run` types a command in the terminal. Every source has a section of its own, all of
// them on the one view: the machine's server first, open, then the public ones, closed until
// they are wanted. Each of those is asked for its objects once its section is open and on
// the screen. What the visitor opens and closes stays so for the next visit.
//
// Returns what is called with the machine's own objects, which says whether they changed.
// `download` makes the button that saves one of the machine's own, by its path,
// and `maker` the line that says which task made it.
export function setUpDrs({ box, hint }, run, { one: download, maker }) {
  const state = new Map();
  let seen = null; // the machine's objects last shown; null before the first look

  const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });
  const row = (into, object, host, fresh) => {
    const tr = into.insertRow();
    if (fresh) {
      tr.className = "fresh";
      tr.onanimationend = () => tr.classList.remove("fresh"); // once, not on every return to the tab
    }
    const link = Object.assign(document.createElement("button"), { type: "button", className: "object", textContent: (host !== LOCAL && object.name?.split("/").pop()) || object.id });
    link.title = `drs://${host}/${object.id}: fetch it over the DRS API`;
    // the machine asks over http, and the page passes it on over https
    link.onclick = () => run(`curl -s ${host}/ga4gh/drs/v1/objects/${object.id} | jq`);
    const locked = host === LOCAL && object.access_methods?.some((m) => m.authorizations?.supported_types?.includes("PassportAuth"));
    tr.insertCell().append(link, ...(locked ? [make("span", "drs-locked", "Needs a GA4GH Passport: see passport.nf")] : host === LOCAL ? [maker(`drs/${object.id}`)] : []));
    tr.insertCell().textContent = size(object.size ?? 0);
    const sum = object.checksums?.find((c) => c.type === "sha-256" || c.type === "sha256") ?? object.checksums?.find((c) => c.type === "md5") ?? object.checksums?.[0];
    const cell = tr.insertCell();
    cell.textContent = sum?.checksum.slice(0, 12) ?? "";
    cell.title = sum ? `${sum.type}: ${sum.checksum}` : "";
    if (host === LOCAL) tr.insertCell().append(...(locked ? [] : [download(`drs/${object.id}`)]));
  };
  const say = (into, text) => {
    const cell = into.insertRow().insertCell();
    cell.colSpan = 4;
    cell.textContent = text;
  };

  // one section a source, with its own table and its own "Show more"
  for (const server of SERVERS) {
    const local = server.host === LOCAL;
    const sec = make("details", "drs-source");
    sec.open = kept()[server.host] ?? local;
    sec.ontoggle = () => {
      if (sec.open !== (kept()[server.host] ?? local)) localStorage.setItem(KEPT, JSON.stringify({ ...kept(), [server.host]: sec.open }));
      if (!sec.open) return;
      coming.unobserve(sec); // look at it afresh, now that it is open
      coming.observe(sec);
    };
    sec.dataset.host = server.host;
    const head = make("summary");
    const count = make("span", "count");
    count.hidden = true;
    head.append(make("b", "", server.name), make("span", "drs-where", `drs://${server.host}/`), count);
    const words = local ? hint : make("p", "hint");
    if (!local) words.innerHTML = server.hint;
    const table = document.createElement("table");
    table.innerHTML = '<thead><tr><th scope="col">Object</th><th scope="col">Size</th><th scope="col">Checksum</th></tr></thead><tbody></tbody>';
    if (local) table.tHead.rows[0].append(document.createElement("td")); // over the download buttons
    const more = Object.assign(make("button", "drs-more", "Show more"), { type: "button" });
    more.hidden = true;
    more.onclick = () => {
      const s = state.get(server.host);
      if (s.objects && s.shown < s.objects.length) { // what it has already said, before asking it for more
        s.shown += PAGE;
        draw(server);
      } else {
        load(server);
      }
    };
    sec.append(head, words, table, more);
    box.append(sec);
    state.set(server.host, { objects: null, page: 0, shown: FIRST, error: "", body: table.tBodies[0], count, more });
  }

  function draw(server, before) {
    const s = state.get(server.host), local = server.host === LOCAL;
    s.body.replaceChildren();
    for (const o of (s.objects ?? []).slice(0, s.shown)) row(s.body, o, server.host, local && before && !before.includes(key(o)));
    if (s.error) say(s.body, `${server.name} can't be reached: ${s.error}.`);
    else if (!s.objects) say(s.body, local ? "The objects appear here once the machine has started." : `Asking ${server.name}…`);
    else if (!s.objects.length) say(s.body, local ? "No objects: ~/drs is empty." : "It lists no objects.");
    s.count.textContent = String(s.objects?.length ?? 0);
    s.count.hidden = !s.objects?.length;
    const rest = (s.objects?.length ?? 0) - s.shown;
    s.more.hidden = (!s.objects && !s.error) || (rest <= 0 && (local || s.all));
    s.more.textContent = s.error ? "Try again" : rest > 0 ? `Show ${rest > PAGE ? PAGE : rest} more` : "Show more";
  }
  async function load(server) {
    const s = state.get(server.host);
    if (s.asking) return;
    s.asking = true;
    s.error = "";
    s.more.disabled = true;
    try {
      // the ones that an example reads come first, by the IDs in its code
      const ids = s.objects || !server.readBy ? [] : (await firstText(server.readBy)).match(/\b[\da-f]{8}(-[\da-f]{4}){3}-[\da-f]{12}\b/g) ?? [];
      const [first, { drs_objects: next = [] }] = await Promise.all([
        Promise.all(ids.map((id) => ask(server.host, `/${id}`))), ask(server.host, `?limit=${PAGE}${server.whole === false ? "" : `&page=${s.page}`}`)]);
      const have = new Set([...s.objects ?? [], ...first].map((o) => o.id));
      s.objects = [...s.objects ?? [], ...first, ...next.filter((o) => !have.has(o.id))];
      s.page++;
      s.all = !next.length || server.whole === false;
    } catch (err) {
      s.error = err.name === "TimeoutError" ? "it took too long" : err.message;
    }
    s.asking = s.more.disabled = false;
    draw(server);
  }
  const key = (o) => `${o.id}:${o.checksums?.[0]?.checksum}`;

  // a public server is asked once its section is open on the screen, and not before: the
  // view is hidden until its tab is picked, so nothing is asked for a tab never opened
  const coming = new IntersectionObserver((entries) => {
    for (const { target, isIntersecting } of entries) {
      if (!isIntersecting || !target.open) continue;
      coming.unobserve(target);
      const server = SERVERS.find((s) => s.host === target.dataset.host);
      if (server && server.host !== LOCAL && !state.get(server.host).objects) load(server);
    }
  }, { threshold: 0.01 });
  for (const sec of box.children) coming.observe(sec);

  for (const server of SERVERS) draw(server);
  return (objects) => {
    const now = objects.map(key);
    if (seen && now.join() === seen.join()) return null;
    const before = seen;
    seen = now;
    state.get(LOCAL).objects = objects;
    draw(SERVERS[0], before);
    return now;
  };
}
