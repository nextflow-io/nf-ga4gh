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
const size = (n) => (n < 1024 ? `${n} B` : n < 2 ** 20 ? `${(n / 1024).toFixed(0)} KiB` : `${(n / 2 ** 20).toFixed(1)} MiB`);
const sum = (list) => list.reduce((total, { bytes }) => total + (bytes || 0), 0);
const outcome = ({ status, ms }) => (status === 429 ? "429, refused" : status || (ms === undefined ? "waiting" : "failed"));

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
      ["Kept by this browser", kept?.usage ? size(kept.usage) : "unknown"],
      ["Processors", `${navigator.hardwareConcurrency ?? "unknown"}${globalThis.crossOriginIsolated ? "" : "; the machine uses one, as the page isn't isolated"}`],
    ],
  };
}

// `lastRun` says what live.js knows of it, and `versions` what is in the demo
export function setUpStats(dialog, lastRun, versions) {
  noteOwn();
  const table = dialog.querySelector("tbody"), facts = dialog.querySelector("dl"), copy = dialog.querySelector("#stats-copy");
  const cells = (r) => [new Date(r.at).toLocaleTimeString([], { hour12: false }), r.file, outcome(r), r.bytes ? size(r.bytes) : "", r.ms === undefined ? "" : secs(r.ms)];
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
  dialog.addEventListener("close", () => clearInterval(timer));
  dialog.addEventListener("click", (e) => e.target === dialog && dialog.close());
  copy.hidden = !navigator.clipboard;
  copy.onclick = async () => {
    const { facts: list, requests } = await gather(lastRun);
    const label = copy.lastChild;
    await navigator.clipboard.writeText([versions(), navigator.userAgent, "", ...list.map(([what, value]) => `- ${what}: ${value}`), "",
      "| Time | File | Status | Size | Took |", "| --- | --- | --- | --- | --- |", ...requests.map((r) => `| ${cells(r).join(" | ")} |`)].join("\n"))
      .then(() => (label.textContent = "Copied"), () => (label.textContent = "Not allowed to copy"));
    setTimeout(() => (label.textContent = "Copy as text"), 1500);
  };
  return () => {
    dialog.showModal();
    show();
    timer = setInterval(show, 1000);
  };
}
