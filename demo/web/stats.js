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

// The stages of the start, from when the visit began: the page may have reloaded once.
// A mark older than the reload it was left for is from a visit that never came back
// (the browser closed the page, or it ran out of memory), and this visit is its own.
const marked = Number(stored(VISIT, 0)) || 0;
let from = performance.timeOrigin - marked < 5 * 60 * 1000 ? marked : performance.timeOrigin;
localStorage.removeItem(VISIT);
export const reloading = () => localStorage.setItem(VISIT, String(from));
// In a frame, the start is when it is asked for (embed.js)
export const begins = () => (from = Date.now());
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
// What the machine is asked for, as soon as the page knows (main.js): a start that
// fails for memory can then say what it was trying to take.
let machine = null;
export const machineIs = (cpus, memoryMiB) => (machine = `${cpus} ${cpus === 1 ? "CPU" : "CPUs"}, ${memoryMiB} MiB`);

// What the page itself takes, where the browser tells (Chrome, on an isolated page).
// It can take a moment, so the window shows the last answer and asks again. The
// machine's memory is one buffer its CPU workers share, and the browser gives it
// to each of them in full: the smallest of them is about that buffer and little
// else, so it is counted once here and taken off the others.
let memory = null;
const once = (seen) => {
  const workers = seen.breakdown.filter((part) => part.bytes && part.attribution?.some((a) => /Worker/.test(a.scope ?? "")));
  if (workers.length < 2) return seen.bytes;
  const shared = Math.min(...workers.map((part) => part.bytes));
  return seen.bytes - shared * (workers.length - 1);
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
      ...(machine ? [["The machine asks for", machine]] : []),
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
  const table = dialog.querySelector("tbody"), facts = dialog.querySelector("dl"), copy = dialog.querySelector("#stats-copy");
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
  // The whole window as text, to paste into a message about a problem
  const asText = async () => {
    const now = await gather(lastRun);
    return [
      ...now.facts.map(([what, value]) => `${what}: ${value}`),
      "",
      "Requests in the last hour",
      ...(now.requests.length ? now.requests.map((r) => cells(r).filter(Boolean).join("  ")) : ["None in the last hour."]),
    ].join("\n");
  };
  let said;
  const label = (text) => {
    copy.lastChild.textContent = text;
    clearTimeout(said);
    said = setTimeout(() => (copy.lastChild.textContent = "Copy report"), 2500);
  };
  copy.onclick = async () => {
    try {
      await navigator.clipboard.writeText(await asText());
      label("Copied");
    } catch {
      // where the browser doesn't allow the clipboard: select it, for the keyboard
      label("Press Ctrl+C");
      const area = Object.assign(document.createElement("textarea"), { value: await asText() });
      area.style.cssText = "position: fixed; top: 0; left: -9999px";
      dialog.append(area);
      area.select();
      area.addEventListener("blur", () => area.remove(), { once: true });
    }
  };
  dialog.addEventListener("close", () => {
    clearInterval(timer);
    label("Copy report");
  });
  dialog.addEventListener("click", (e) => e.target === dialog && dialog.close());
  return () => {
    dialog.showModal();
    show();
    askMemory();
    timer = setInterval(show, 1000);
  };
}
