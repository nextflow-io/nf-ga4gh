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
const size = (n) => (n < 1024 ? `${n} B` : n < 2 ** 20 ? `${(n / 1024).toFixed(1)} KiB` : n < 2 ** 30 ? `${(n / 2 ** 20).toFixed(1)} MiB` : `${(n / 2 ** 30).toFixed(1)} GiB`);
const ask = async (host, path) => {
  const res = await fetch(`https://${host}/ga4gh/drs/v1/objects${path}`, { headers: { accept: "application/json" }, signal: AbortSignal.timeout(20_000) });
  if (!res.ok) throw new Error(`it answered ${res.status}`);
  return res.json();
};

// `run` types a command in the terminal. Returns what is called with the machine's own
// objects, which says whether they have changed.
export function setUpDrs({ choice, hint, body, more }, run) {
  const localHint = hint.innerHTML, state = new Map(SERVERS.map((s) => [s.host, { objects: null, page: 0, error: "" }]));
  let current = SERVERS[0], seen = null; // the machine's objects last shown; null before the first look

  const row = (object, host, fresh) => {
    const tr = body.insertRow();
    if (fresh) {
      tr.className = "fresh";
      tr.onanimationend = () => tr.classList.remove("fresh"); // once, not on every return to the tab
    }
    const link = Object.assign(document.createElement("button"), { type: "button", className: "object", textContent: (host !== LOCAL && object.name?.split("/").pop()) || object.id });
    link.title = `drs://${host}/${object.id}: fetch it over the DRS API`;
    // the machine asks over http, and the page passes it on over https
    link.onclick = () => run(`curl -s ${host}/ga4gh/drs/v1/objects/${object.id} | jq`);
    tr.insertCell().append(link);
    tr.insertCell().textContent = size(object.size ?? 0);
    const sum = object.checksums?.find((c) => c.type === "sha-256" || c.type === "sha256") ?? object.checksums?.find((c) => c.type === "md5") ?? object.checksums?.[0];
    const cell = tr.insertCell();
    cell.textContent = sum?.checksum.slice(0, 12) ?? "";
    cell.title = sum ? `${sum.type}: ${sum.checksum}` : "";
  };
  const say = (text) => {
    const cell = body.insertRow().insertCell();
    cell.colSpan = 3;
    cell.textContent = text;
  };
  function draw(before) {
    const { objects, error, all } = state.get(current.host), local = current.host === LOCAL;
    hint.innerHTML = local ? localHint : current.hint;
    for (const b of choice.children) b.setAttribute("aria-pressed", String(b.dataset.host === current.host));
    body.replaceChildren();
    for (const o of objects ?? []) row(o, current.host, local && before && !before.includes(key(o)));
    if (error) say(`${current.name} can't be reached: ${error}.`);
    else if (!objects) say(local ? "The objects appear here once the machine has started." : `Asking ${current.name}…`);
    else if (!objects.length) say(local ? "No objects: ~/drs is empty." : "It lists no objects.");
    more.hidden = local || (!objects && !error) || all;
    more.textContent = error ? "Try again" : "Show more";
  }
  async function load(server) {
    const s = state.get(server.host);
    if (s.asking) return;
    s.asking = true;
    s.error = "";
    more.disabled = true;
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
    s.asking = more.disabled = false;
    if (current === server) draw();
  }
  const key = (o) => `${o.id}:${o.checksums?.[0]?.checksum}`;
  for (const server of SERVERS) {
    const b = Object.assign(document.createElement("button"), { type: "button", textContent: server.tab, title: `drs://${server.host}/` });
    b.dataset.host = server.host;
    b.onclick = () => {
      current = server;
      draw();
      if (server.host !== LOCAL && !state.get(server.host).objects) load(server);
    };
    choice.append(b);
  }
  more.onclick = () => load(current);
  draw();
  return (objects) => {
    const now = objects.map(key);
    if (seen && now.join() === seen.join()) return null;
    const before = seen;
    seen = now;
    state.get(LOCAL).objects = objects;
    if (current.host === LOCAL) draw(before);
    return now;
  };
}
