// "Performance and network", which the button under the terminal opens: how long the start took,
// and what this browser has asked the site's host for in the last hour. GitHub Pages
// limits how much a network may ask for, so this helps to see what used it up. All of it
// stays in the browser, unless someone copies it.
const KEY = "requests", VISIT = "visit", STARTS = "starts";
const HOUR = 60 * 60 * 1000, MOST = 200;

const stored = (key, none) => {
  try {
    return JSON.parse(localStorage.getItem(key)) ?? none;
  } catch {
    return none;
  }
};
const recent = () => stored(KEY, []).filter(({ at }) => Date.now() - at < HOUR);

// One request, as steady.js reports it: again as it goes on, with the same `id`
export function noteRequest({ id, url, at, status, bytes, ms }) {
  const entry = { id, file: new URL(url, location.href).pathname.split("/").pop() || "index.html", at, status, bytes, ms };
  const all = recent(), i = all.findIndex((other) => other.id === id);
  if (i < 0) all.push(entry);
  else all[i] = entry;
  try {
    localStorage.setItem(KEY, JSON.stringify(all.slice(-MOST)));
  } catch { /* full, or not allowed: it does without */ }
}

// The page and its script, which the browser fetched itself. sw.js says if it had them
// (Server-Timing), and without it nothing was transferred if the browser did.
function noteOwn() {
  const script = document.querySelector("script[data-kept]")?.src;
  for (const e of [...performance.getEntriesByType("navigation"), ...performance.getEntriesByType("resource").filter((r) => r.name === script)]) {
    const said = e.serverTiming?.find(({ name }) => ["kept", "asked"].includes(name))?.name;
    if (said ? said === "kept" : !e.transferSize) continue;
    noteRequest({ id: `${performance.timeOrigin + e.startTime}`, url: e.name, at: performance.timeOrigin + e.startTime, status: e.responseStatus || 200, bytes: e.transferSize || e.encodedBodySize, ms: e.duration });
  }
}

// The stages of the start, from when the visit began: the page may have reloaded once
const from = stored(VISIT, 0) || performance.timeOrigin;
localStorage.removeItem(VISIT);
export const reloading = () => localStorage.setItem(VISIT, String(from));
const stages = [];
export const mark = (what) => stages.push([what, Date.now() - from]);

// How long the last starts took, this one first: to see what a release changed
const starts = stored(STARTS, []);
export function noteStart() {
  starts.unshift(Date.now() - from);
  starts.splice(6);
  try {
    localStorage.setItem(STARTS, JSON.stringify(starts));
  } catch { /* it does without */ }
}

// The longest that the page didn't answer, where the browser says (Chrome)
let freeze = null;
if (globalThis.PerformanceObserver?.supportedEntryTypes?.includes("longtask")) {
  freeze = 0;
  new PerformanceObserver((list) => { for (const { duration } of list.getEntries()) freeze = Math.max(freeze, duration); }).observe({ type: "longtask", buffered: true });
}

const secs = (ms) => `${(ms / 1000).toFixed(1)} s`;
const size = (n) => (n < 1024 ? `${n} B` : n < 2 ** 20 ? `${(n / 1024).toFixed(0)} KiB` : n < 2 ** 30 ? `${(n / 2 ** 20).toFixed(1)} MiB` : `${(n / 2 ** 30).toFixed(2)} GiB`);
const sum = (list) => list.reduce((total, { bytes }) => total + (bytes || 0), 0);
const outcome = ({ status, ms }) => (status === 429 ? "429, refused" : status || (ms === undefined ? "waiting" : "failed"));

const cells = (r) => [new Date(r.at).toLocaleTimeString([], { hour12: false }), r.file, outcome(r), r.bytes ? size(r.bytes) : "", r.ms === undefined ? "" : secs(r.ms)];
// What the page itself takes, where the browser tells (Chrome, on an isolated page).
// It can take a moment, so the window shows the last answer and asks again. The
// machine's memory is one shared buffer, which the browser counts once per CPU
// worker, so the ones of the same size are counted once here.
let memory = null;
const once = (seen) => {
  const workers = seen.breakdown.filter((part) => part.bytes && part.attribution?.some((a) => /Worker/.test(a.scope ?? "")));
  const biggest = Math.max(0, ...workers.map((part) => part.bytes));
  const same = workers.filter((part) => Math.abs(part.bytes - biggest) < biggest * 0.02).length;
  return seen.bytes - biggest * Math.max(0, same - 1);
};
async function askMemory() {
  if (!globalThis.crossOriginIsolated || !performance.measureUserAgentSpecificMemory) return;
  const seen = await performance.measureUserAgentSpecificMemory().catch(() => null);
  if (seen) memory = once(seen);
}

async function gather(lastRun) {
  const requests = recent().sort((a, b) => b.at - a.at), visit = requests.filter(({ at }) => at >= from - 50);
  const count = (list) => `${list.length} ${list.length === 1 ? "request" : "requests"}, ${size(sum(list))}`;
  const refused = requests.filter(({ status }) => status === 429).length;
  const run = lastRun();
  const kept = await navigator.storage?.estimate?.().catch(() => null);
  return {
    requests,
    facts: [
      ...stages.map(([what, ms]) => [what, secs(ms)]),
      ...(starts.length > 1 ? [["Starts before that", `${starts.slice(1).map((ms) => (ms / 1000).toFixed(1)).join(", ")} s`]] : []),
      ...(run ? [["Last workflow", `${run[0].length > 18 ? `${run[0].slice(0, 17)}…` : run[0]}, ${secs(run[1])}`]] : []),
      ...(freeze === null ? [] : [["Longest freeze", secs(freeze)]]),
      ["This visit", count(visit)],
      ["Last hour", count(requests)],
      ["Refused by GitHub (429)", refused ? `${refused} in the last hour` : "none in the last hour"],
      ["Kept by this browser", kept?.usage ? `${size(kept.usage)}${kept.quota ? ` of ${size(kept.quota)} this site may use` : ""}` : "unknown"],
      ...(memory ? [["Memory this tab uses", size(memory)]] : []),
      ["Processors", `${navigator.hardwareConcurrency ?? "unknown"}${globalThis.crossOriginIsolated ? "" : "; the machine uses one, as the page isn't isolated"}`],
    ],
  };
}

// The same for report.js, without the time of day
export async function statsFor(lastRun) {
  const { facts, requests } = await gather(lastRun);
  return { from, facts, requests: requests.map((r) => ({ at: r.at, cells: cells(r).slice(1) })) };
}

// `lastRun` says what live.js knows of it
export function setUpStats(dialog, lastRun) {
  noteOwn();
  const table = dialog.querySelector("tbody"), facts = dialog.querySelector("dl"), fresh = dialog.querySelector("#stats-fresh");
  let timer;
  const show = async () => {
    const now = await gather(lastRun);
    facts.replaceChildren(...now.facts.flatMap(([what, value]) => [["dt", what], ["dd", value]].map(([tag, textContent]) => Object.assign(document.createElement(tag), { textContent }))));
    table.replaceChildren(...now.requests.map((r) => {
      const row = document.createElement("tr");
      row.classList.toggle("refused", r.status === 429);
      for (const text of cells(r)) row.insertCell().textContent = text;
      return row;
    }));
    if (!now.requests.length) table.insertRow().insertCell().textContent = "None in the last hour.";
  };
  // Everything this site keeps in the browser: its files and its settings, and nothing else
  let asked = false;
  const startFresh = async () => {
    if (!asked) {
      asked = true;
      fresh.textContent = "Clear it and reload?";
      fresh.classList.add("sure");
      return;
    }
    fresh.disabled = true;
    fresh.textContent = "Clearing\u2026";
    try {
      localStorage.clear();
    } catch { /* not allowed: the rest still goes */ }
    for (const name of await caches?.keys().catch(() => []) ?? []) await caches.delete(name).catch(() => {});
    location.reload();
  };
  fresh.onclick = startFresh;
  dialog.addEventListener("close", () => {
    clearInterval(timer);
    asked = false;
    fresh.textContent = "Start fresh";
    fresh.classList.remove("sure");
  });
  dialog.addEventListener("click", (e) => e.target === dialog && dialog.close());
  return () => {
    dialog.showModal();
    show();
    askMemory();
    timer = setInterval(show, 1000);
  };
}
