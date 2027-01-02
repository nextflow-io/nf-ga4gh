// Restores the saved demo machine in this tab and connects a terminal to it.
import { setUpReport } from "./report.js"; // first, as it notes the errors
import { showDiagram } from "./diagram.js";
import { EXAMPLES, HOME, remember, takesFor } from "./examples.js";
import { connect, connected, firstText, look, nameOf, onMoved, onSee, pills, put, resolve, shortPath, turnOff, whereIs, write } from "./example-files.js";
import { setUpDrs } from "./drs.js";
import { setUpQueue } from "./queue.js";
import { NEEDS_WORKER, SOURCES, WHY, hostRoutes } from "./hosts.js";
import { setUpMenu } from "./menu.js";
import { setUpResults } from "./results.js";
import { FilesFs, PLACE, askForFiles, filesFs, uploadBox } from "./picked.js";
import { busy, setUpTasks } from "./task-list.js";
import { tes } from "./tes.js";
import { setUpLive } from "./live.js";
import { setUpPlugin } from "./plugin.js";
import { copyLink, linked, linkTo, unlink } from "./share.js";
import { embedded, start, started, takenOver, waits } from "./embed.js";
import { COMPLIANCE, setUpCompliance } from "./compliance.js";
import { credits, line, link, named, projects } from "./credits.js";
import { editor } from "./editor.js";
import { text as fileText } from "./files.js";
import { startLoading } from "./loading.js";
import { setUpDirectDashboard } from "./dashboard.js";
import { begins, machineIs, mark, noteRequest, noteStart, reloading, setUpStats, statsFor } from "./stats.js";
import { steady } from "./steady.js";
import { setUpSheet } from "./sheet.js";
import { checkSupport, createKernel, decodeSnapshot, loadKernelModule } from "./unkernel/web.mjs";
import { Terminal } from "./xterm/xterm.mjs";
import { FitAddon } from "./xterm/addon-fit.mjs";
import { WebLinksAddon } from "./xterm/addon-web-links.mjs";

const $ = (id) => document.getElementById(id);
// a group of examples, as an id: "Real data, from public sites" -> "group-real-data-from-public-sites"
const groupId = (group) => `group-${group.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "")}`;
const root = document.documentElement;
const phone = matchMedia("(max-width: 760px)"); // as in style.css: one view at a time
const touch = matchMedia("(pointer: coarse)");

// Focusing the terminal opens a touch screen's keyboard, over half of the
// page, so there only a tap on the terminal does it.
// In a frame, only once the reader is in it: the focus is the page's around it until then.
const focusTerminal = () => touch.matches || (embedded && !document.hasFocus()) || term?.focus();

// How far the machine has got: the pill at the bottom of the terminal fills up,
// and the animation over it comes together. Screen readers get the stage, not
// each change of the detail.
let loading = null; // the animation, until the machine has started
let retryAt = 0; // when to ask GitHub again, after it refused a download
let placeHint = null; // set once the terminal has its block: it puts the blocks on their line
let writeReport = null; // set once the page is up: fills the report's links in, for GitHub
function status(stage, detail = "") {
  $("error").hidden = true;
  showToast();
  if (pending && retryAt < Date.now()) [stage, detail] = [`Up next: ${pending}`, ""];
  const [first, second] = $("toast-text").children;
  if (first.textContent !== stage) first.textContent = stage;
  second.textContent = detail;
}
// The pill rises into place at the foot of the terminal, and fades out when it is done
// (style.css). Every message stands on that one spot.
function showToast(again = false) {
  const el = $("toast");
  clearTimeout(toast.timer);
  if (!el.hidden && !el.classList.contains("closing") && !again) return;
  el.hidden = false;
  el.classList.remove("opening", "closing");
  void el.offsetWidth; // from the start, if it was already opening
  el.classList.add("opening");
  placeHint?.();
}
function hideToast() {
  const el = $("toast");
  clearTimeout(toast.timer);
  if (el.hidden) return;
  el.classList.remove("opening");
  el.classList.add("closing");
  const closed = () => {
    if (!el.classList.contains("closing")) return;
    el.hidden = true;
  };
  el.onanimationend = (e) => e.target === el && closed();
  toast.timer = setTimeout(closed, 1000); // a tab in the background doesn't animate
}
function progress(fraction) {
  $("progress").value = fraction;
  loading?.progress(fraction);
}
// What went wrong has the terminal to itself, and as much room as it needs.
function failed(text) {
  start(); // in a frame, it takes the start button's place
  loading?.stop();
  loading = null;
  $("animation").hidden = true;
  $("toast").hidden = true;
  $("about").close(); // these would be over the message
  $("stats").close();
  $("error-text").textContent = text;
  $("error").hidden = false;
  writeReport?.(); // "Report this" carries what went wrong
}
function animate() {
  $("animation").hidden = false;
  loading = startLoading($("animation"), covered);
}

// Whether the guide or its numbers are over the page.
const covered = () => $("about").open;

// Something is being asked for again: until the machine is there the page says so where
// it says the rest, and after that only if the server wants fewer requests.
function waiting(limited) {
  const starting = $("terminal").classList.contains("waiting");
  if (limited) retryAt = Date.now() + limited * 1000;
  if (starting) status(limited ? "GitHub limits downloads." : "Waiting for the network…", limited ? `Again in ${limited} s` : "");
  else if (limited) toast(`GitHub limits downloads from your network for now. Trying again in ${limited} seconds.`, Math.min(limited, 10));
}
const fetchSteadily = steady({ waiting, seen: noteRequest });
// the worker that reads the machine's disk (site.mjs)
if (globalThis.BroadcastChannel) new BroadcastChannel("nf-ga4gh-disk").onmessage = ({ data }) => (data.request ? noteRequest(data.request) : waiting(data.limited));

// Fetches a file of the site and reads it.
async function get(file, read, init) {
  try {
    const res = await fetchSteadily(file, init);
    if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
    return await read(res);
  } catch (err) {
    throw Object.assign(new Error(`could not download ${file} (${err.message})`), { download: true });
  }
}

const mib = (n) => (n / 2 ** 20).toFixed(0);

// The snapshot that createKernel restores, made from its parts as they arrive.
// The parts stay in pieces: unkernel, as site.mjs patches it, copies them into
// the machine's memory one by one and frees each. Putting them together first
// would take the machine's memory twice over, which is more than phones have.
//
// The first part starts with a header, then every part is whole records: a
// block's number (4 bytes), and its 64 KiB of the machine's memory. unkernel
// doesn't document that, and package.json pins its version: check this when
// upgrading it.
function snapshotFrom(parts) {
  const [first] = parts;
  const view = new DataView(first.buffer, first.byteOffset);
  const at = 12 + view.getUint32(8, true);
  const header = JSON.parse(new TextDecoder().decode(first.subarray(12, at)));
  const start = at + header.inputBytes;
  // unkernel reads the header, as that of a snapshot with no memory
  const json = new TextEncoder().encode(JSON.stringify({ ...header, chunks: 0, memoryBytes: 0 }));
  const empty = new Uint8Array(12 + json.length + header.inputBytes);
  empty.set(first.subarray(0, 8));
  new DataView(empty.buffer).setUint32(8, json.length, true);
  empty.set(json, 12);
  empty.set(first.subarray(at, start), 12 + json.length);
  const records = parts.map((part, i) => (i ? part : part.subarray(start)));
  if (records.reduce((sum, r) => sum + r.length, 0) !== header.chunks * (4 + 65536)) {
    throw new Error("the snapshot is not in the expected format");
  }
  const byteLength = header.memoryBytes;
  return { ...decodeSnapshot(empty), memory: { byteLength, buffer: { byteLength }, records } };
}

// Starts workers that decompress zstd (unzstd.js). Each is given all of its
// code at once, as a blob: WebKit (Safari, and every browser on iPhones)
// blocks a worker's own imports where the page is cross-origin isolated by
// its service worker. `run` resolves to the decompressed bytes, and rejects if
// the worker failed, even before it was given anything to do.
async function startUnzstd(count) {
  const code = await fileText("unpack.js"); // fzstd and unzstd.js (site.mjs)
  const url = URL.createObjectURL(new Blob([code], { type: "text/javascript" }));
  return Array.from({ length: count }, () => {
    const worker = new Worker(url, { type: "module" });
    const failed = new Promise((_, reject) => {
      worker.onerror = (e) => reject(new Error(`could not decompress the machine: ${e.message || "a worker did not start"}`));
    });
    failed.catch(() => {}); // reported by run
    return {
      run: (bytes, size) => Promise.race([failed, new Promise((resolve, reject) => {
        worker.onmessage = ({ data }) => (data.error ? reject(new Error(data.error)) : resolve(data.out));
        worker.postMessage({ bytes, size }, [bytes.buffer]);
      })]),
      stop: () => worker.terminate(),
    };
  });
}

// Download the snapshot's parts, which are several to a file, and decompress each
// one in a worker as soon as it arrives. Returns the snapshot, for createKernel.
//
// The browser keeps the parts, compressed, so that the next visit needn't
// download them. Their names have a hash of what is in them, so a part that is
// kept is the right one; those of an older machine are deleted. Where the
// browser won't keep them (it is full, or the window is private), the page
// downloads them each time.
const KEPT = "machine";
const keptAs = ({ file, at }) => `${file}?at=${at}`;
async function openKept(parts, kernel) {
  try {
    const kept = await caches.open(KEPT);
    const names = new Set([...parts.map(keptAs), kernel].filter(Boolean).map((name) => new URL(name, location.href).href));
    for (const request of await kept.keys()) if (!names.has(request.url)) await kept.delete(request);
    return kept;
  } catch {
    return null;
  }
}

// unkernel itself, which the browser keeps too. Its name has a hash of what is in it (site.mjs).
async function getKernel({ kernel }, kept) {
  const wasm = { headers: { "content-type": "application/wasm" } };
  const had = kernel && await kept?.match(kernel).catch(() => null);
  if (had) return had.arrayBuffer();
  const bytes = await get(kernel ?? "unkernel/unkernel.wasm", (res) => res.arrayBuffer());
  if (kernel) kept?.put(kernel, new Response(bytes, wasm)).catch(() => {}); // a copy
  return bytes;
}

// Compiles it. Firefox gives all of a site's tabs one limit for compiled code, and
// that of a closed tab, or of the page before a reload, can count until it is cleaned
// up. So this waits, and tries again.
async function compileKernel(info, kept) {
  const bytes = new Uint8Array(await getKernel(info, kept));
  for (const wait of [2000, 5000, 0]) {
    try {
      return await loadKernelModule(bytes, { smp: info.cpus > 1 });
    } catch (err) {
      if (!wait || !outOfMemory(err)) throw err;
      console.warn(`${err.message}: trying again in ${wait / 1000} s`);
      await new Promise((resolve) => setTimeout(resolve, wait));
    }
  }
}
const outOfMemory = (err) => err.stage === "memory" || /out of memory|allocat/i.test(err.message);

// `ready` settles when the workers may start, and the machine take its memory
async function download(parts, { compressedBytes }, kept, ready) {
  const decompressed = [];
  const workers = await startUnzstd(Math.min(4, navigator.hardwareConcurrency || 1));
  let got = 0;
  let fetched = false; // whether any of it was not kept
  let unpacked = 0;
  let over = false; // done or failed: what is still downloading says no more
  let next = 0;
  let heard = Date.now(); // when the last bytes came
  const show = () => {
    if (over) return;
    // starting it is the last tenth
    progress(0.8 * got / compressedBytes + 0.1 * unpacked / parts.length);
    const far = `${mib(got)} of ${mib(compressedBytes)} MiB`, wait = Math.ceil((retryAt - Date.now()) / 1000);
    if (got === compressedBytes) status("Unpacking the machine…");
    else if (wait > 0) status("GitHub limits downloads.", `${far}. Again in ${wait} s`);
    else if (fetched && Date.now() - heard > 5000) status("Waiting for the network…", far);
    else if (fetched) status("Downloading the machine…", far);
    else status("Loading the machine…");
  };
  const keptPart = async (part) => {
    const bytes = await kept?.match(keptAs(part)).then((res) => res?.arrayBuffer()).catch(() => null);
    if (bytes?.byteLength !== part.size) return null;
    got += part.size;
    show();
    return new Uint8Array(bytes);
  };
  // Fetches parts of one file, the first of `wanted` to the last, and passes each on
  const fetchParts = (wanted, each) => {
    const from = wanted[0].at, last = wanted.at(-1), to = last.at + last.size;
    fetched = true;
    return get(last.file, async (res) => {
      let at = res.status === 206 ? from : 0; // in the file
      let i = 0, bytes = new Uint8Array(wanted[0].size);
      for (const reader = res.body.getReader(); i < wanted.length;) {
        const { done, value } = await reader.read();
        if (done) break;
        for (let read = 0; read < value.length && i < wanted.length;) {
          const part = wanted[i], into = at + read - part.at;
          if (into < 0) { // before it: a part that is kept
            read += Math.min(-into, value.length - read);
            continue;
          }
          const some = value.subarray(read, read + part.size - into);
          bytes.set(some, into);
          read += some.length;
          got += some.length;
          if (into + some.length < part.size) continue;
          kept?.put(keptAs(part), new Response(bytes)).catch(() => {}); // a copy; not worth waiting for
          each(part, bytes);
          if (++i < wanted.length) bytes = new Uint8Array(wanted[i].size);
        }
        at += value.length;
        heard = Date.now();
        show();
      }
      if (i < wanted.length) throw new Error(`got ${at} of ${to} bytes`);
    }, { headers: { range: `bytes=${from}-${to - 1}` } }); // so that steady() can go on where it was cut
  };
  // Each worker decompresses one part at a time, in the order they arrive.
  const queues = workers.map(() => ready);
  let turn = 0;
  const unzstd = (part, bytes) => {
    const i = turn++ % workers.length;
    queues[i] = queues[i].then(() => workers[i].run(bytes, part.bytes)).then((data) => {
      decompressed[parts.indexOf(part)] = data;
      unpacked++;
      show();
    });
    return queues[i];
  };
  // Four files at once: the parts that were kept, then the others
  const files = [...Map.groupBy(parts, (part) => part.file).values()];
  const lane = async () => {
    const decoded = [];
    while (next < files.length) {
      const missing = [];
      for (const part of files[next++]) {
        const bytes = await keptPart(part);
        if (bytes) decoded.push(unzstd(part, bytes));
        else missing.push(part);
      }
      if (missing.length) await fetchParts(missing, (part, bytes) => decoded.push(unzstd(part, bytes)));
    }
    await Promise.all(decoded);
  };
  // while nothing arrives, too: one file may wait after the others are done
  const clock = setInterval(show, 1000);
  try {
    await Promise.all([lane(), lane(), lane(), lane()]);
  } finally {
    clearInterval(clock);
    over = true;
    workers.forEach((w) => w.stop());
  }
  return snapshotFrom(decompressed);
}

// The machine was saved with a network device, so a restore needs one. This one has no
// proxy to the internet behind it -- the Wisp server it names is never there -- so the
// machine reaches the hosts in `hostRoutes()`, which the page asks for, and nothing else.
const network = (viaWorker) => ({ kind: "net", backend: { kind: "wisp", servers: "wss://127.0.0.1:9/", routes: hostRoutes(viaWorker) } });

// The light and dark toggle: the page's colours, and the terminal's to match.
// It shows a sun on the dark theme (click for light) and a moon on the light.
let term; // the terminal, once it exists

function terminalTheme() {
  const css = getComputedStyle(document.documentElement);
  const v = (name) => css.getPropertyValue(name).trim();
  return { background: v("--term"), foreground: v("--term-fg"), cursor: v("--term-fg"), cursorAccent: v("--term") };
}
// A program's own colours can be hard to read on the page's, most of all on white:
// xterm.js changes those by as much as it takes, and leaves the others as they are.
const CONTRAST = 4.5;

function setIcon(button, name) {
  button.querySelector("use").setAttribute("href", `icons.svg#${name}`);
}

function setLabel(button, label) {
  button.setAttribute("aria-label", label);
  button.title = label;
}

function setUpThemes() {
  const toggle = $("theme");
  const show = () => {
    const light = document.documentElement.dataset.theme === "light";
    setIcon(toggle, light ? "moon" : "sun");
    setLabel(toggle, light ? "Switch to the dark theme" : "Switch to the light theme");
  };
  show();
  toggle.onclick = () => {
    const theme = document.documentElement.dataset.theme === "light" ? "dark" : "light";
    document.documentElement.dataset.theme = theme;
    localStorage.setItem("theme", theme);
    unlink("theme");
    show();
    if (term) term.options.theme = terminalTheme();
  };
}

// Hiding and resizing the dashboard panel; the page remembers both.
const PANEL = [10, 90]; // in a link, its part of the window's width, in percent
function setUpPanel() {
  const toggle = $("panel");
  const show = () => {
    const hidden = root.dataset.panel === "hidden";
    setIcon(toggle, hidden ? "layout-sidebar-right-expand" : "layout-sidebar-right-collapse");
    setLabel(toggle, hidden ? "Show the dashboard panel" : "Hide the dashboard panel");
    toggle.setAttribute("aria-expanded", String(!hidden));
  };
  const set = (hidden) => {
    if (hidden) root.dataset.panel = "hidden";
    else delete root.dataset.panel;
    localStorage.setItem("panel", hidden ? "hidden" : "shown");
    unlink("panel");
    show();
    document.dispatchEvent(new Event("viewchange"));
  };
  show();
  toggle.onclick = () => set(root.dataset.panel !== "hidden");
  $("panel-close").onclick = () => {
    set(true);
    toggle.focus();
  };

  // The splitter: drag it, or use the arrow keys; a double-click resets it.
  const splitter = $("splitter");
  const width = (px) => {
    const w = Math.round(Math.min(Math.max(px, 256), window.innerWidth - 320));
    root.style.setProperty("--panel", `${w}px`);
    localStorage.setItem("panelWidth", String(w));
    unlink("panel");
  };
  const share = linked("panel", PANEL), saved = Number(localStorage.getItem("panelWidth"));
  if (share) root.style.setProperty("--panel", `${share}vw`);
  else if (saved) root.style.setProperty("--panel", `${saved}px`);
  splitter.addEventListener("pointerdown", (e) => {
    splitter.setPointerCapture(e.pointerId);
    splitter.classList.add("dragging");
    document.body.classList.add("resizing");
  });
  splitter.addEventListener("pointermove", (e) => {
    if (splitter.hasPointerCapture(e.pointerId)) width(window.innerWidth - e.clientX - 3);
  });
  const stop = () => {
    splitter.classList.remove("dragging");
    document.body.classList.remove("resizing");
  };
  splitter.addEventListener("pointerup", stop);
  splitter.addEventListener("pointercancel", stop);
  splitter.addEventListener("dblclick", () => {
    root.style.removeProperty("--panel");
    localStorage.removeItem("panelWidth");
    unlink("panel");
  });
  splitter.addEventListener("keydown", (e) => {
    const step = e.shiftKey ? 128 : 32;
    const now = $("tasks").getBoundingClientRect().width;
    if (e.key === "ArrowLeft") width(now + step);
    else if (e.key === "ArrowRight") width(now - step);
    else return;
    e.preventDefault();
  });
}

// The terminal's text size: 15 px to start with (14 on phones), 8 to 28 with the buttons
// (or ?font=N in a link, see share.js); the page remembers it.
// The panel's views: the TES tasks, the DRS objects drs-lite serves, the files
// with the examples, and the diagram of the last run.
const TABS = ["tes", "drs", "examples", "live"];
function setUpPanelTabs() {
  const tabs = TABS.map((view) => $(`tab-${view}`));
  const select = (tab, focus = false, keep = true) => {
    for (const t of tabs) {
      const on = t === tab;
      t.setAttribute("aria-selected", on);
      t.tabIndex = on ? 0 : -1;
      $(t.getAttribute("aria-controls")).hidden = !on;
    }
    $("tasks").dataset.view = tab.id.slice(4);
    if (keep) {
      localStorage.setItem("panelTab", $("tasks").dataset.view);
      unlink("tab");
    }
    document.dispatchEvent(new Event("viewchange"));
    if (focus) tab.focus();
    // in a narrow panel. Not as the page opens: in a frame it scrolls the page around it too
    if (keep) tab.scrollIntoView({ block: "nearest", inline: "nearest" });
  };
  for (const t of tabs) {
    t.onclick = () => select(t);
    t.onkeydown = (e) => {
      const i = tabs.indexOf(t);
      if (e.key === "ArrowRight" || e.key === "ArrowLeft") {
        e.preventDefault();
        select(tabs[(i + (e.key === "ArrowRight" ? 1 : tabs.length - 1)) % tabs.length], true);
      }
    };
  }
  select(tabs.find((t) => t.id === `tab-${linked("tab", TABS) ?? localStorage.getItem("panelTab")}`) ?? tabs[0], false, false);
}

// Phones show one view at a time: the terminal, or one of the panel's.
function setUpViews() {
  const buttons = [...$("views").children];
  showView = (view, tab = true) => { // the tab too, unless it is there already
    root.dataset.view = view;
    for (const b of buttons) {
      if (b.dataset.view === view) b.setAttribute("aria-current", "page");
      else b.removeAttribute("aria-current");
    }
    if (view === "terminal" || !tab) document.dispatchEvent(new Event("viewchange"));
    else $(`tab-${view}`).click();
  };
  for (const b of buttons) b.onclick = () => showView(b.dataset.view);
  const share = phone.matches && linked("tab", TABS);
  showView(share || "terminal", false);
}
let showView;

// Shows one of the panel's views, with the panel if it is hidden
function openView(view) {
  if (root.dataset.panel === "hidden") $("panel").click();
  showView(view);
}

// Whether one of the panel's views is on the screen.
const shown = (view) => $("tasks").dataset.view === view &&
  (phone.matches ? root.dataset.view === view : root.dataset.panel !== "hidden");

// A touch screen's keyboard: the page takes the height it leaves, and a row
// of keys that it doesn't have shows over it.
let ctrl = false; // Ctrl was tapped: it goes with the next key
function setCtrl(on) {
  ctrl = on;
  $("keys").querySelector("[data-key=ctrl]").setAttribute("aria-pressed", String(on));
}

function setUpKeyboard(send) {
  const typing = () => {
    const on = touch.matches && document.activeElement === term.textarea;
    root.toggleAttribute("data-typing", on);
    if (!on) setCtrl(false);
  };
  term.textarea.addEventListener("focus", typing);
  term.textarea.addEventListener("blur", typing);

  const visible = window.visualViewport;
  const fitVisible = () => {
    // not for a pinch zoom, which also makes the visible part smaller
    const covered = visible.scale === 1 && window.innerHeight - visible.height > 100;
    if (covered) root.style.setProperty("--visible", `${Math.round(visible.height)}px`);
    else root.style.removeProperty("--visible");
    if (covered) window.scrollTo(0, 0); // iPhones push the page up for the keyboard
  };
  visible?.addEventListener("resize", fitVisible);

  const arrow = (letter) => (term.modes.applicationCursorKeysMode ? "\x1bO" : "\x1b[") + letter;
  const keys = {
    esc: () => send("\x1b"),
    tab: () => send("\t"),
    ctrl: () => setCtrl(!ctrl),
    up: () => send(arrow("A")),
    down: () => send(arrow("B")),
    right: () => send(arrow("C")),
    left: () => send(arrow("D")),
    done: () => term.blur(),
  };
  for (const button of $("keys").children) {
    button.addEventListener("mousedown", (e) => e.preventDefault()); // the terminal keeps the keyboard
    button.onclick = () => keys[button.dataset.key]();
  }
}

// xterm.js doesn't scroll by touch: drag the terminal's text, or flick it.
function setUpTouchScroll() {
  const box = $("terminal");
  let y = null; // where the finger was
  let speed = 0; // pixels a millisecond
  let when = 0;
  let rest = 0; // pixels short of a whole line
  let coasting = 0;
  const scroll = (px) => {
    const line = box.querySelector(".xterm-screen").clientHeight / term.rows;
    rest += px;
    const lines = Math.trunc(rest / line);
    rest -= lines * line;
    if (lines) term.scrollLines(lines);
  };
  box.addEventListener("touchstart", (e) => {
    cancelAnimationFrame(coasting);
    y = e.touches.length === 1 ? e.touches[0].clientY : null;
    speed = rest = 0;
    when = e.timeStamp;
  }, { passive: true });
  box.addEventListener("touchmove", (e) => {
    if (y === null || e.touches.length !== 1) return;
    const moved = y - e.touches[0].clientY;
    y = e.touches[0].clientY;
    speed = moved / Math.max(1, e.timeStamp - when);
    when = e.timeStamp;
    scroll(moved);
  }, { passive: true });
  box.addEventListener("touchend", (e) => {
    y = null;
    if (e.timeStamp - when > 60) return; // the finger had stopped
    let last = performance.now();
    const coast = (now) => {
      scroll(speed * (now - last));
      speed *= 0.997 ** (now - last);
      last = now;
      if (Math.abs(speed) > 0.05) coasting = requestAnimationFrame(coast);
    };
    coasting = requestAnimationFrame(coast);
  });
}

// A browser that runs out of memory reloads the page, which would then start
// the machine, and run out, again and again. So the page leaves a note of what
// it is doing, while it starts the machine or a command runs, and takes it back
// when that is done or the page is left the usual way. A page that finds a
// note asks before trying again.
const DOING = "doing";
const note = (what) => localStorage.setItem(DOING, JSON.stringify({ what, at: Date.now() }));
const clearNote = () => localStorage.removeItem(DOING);
window.addEventListener("pagehide", clearNote);

// What the page was doing when the browser closed it, if it did.
function closedWhile() {
  const { what, at } = JSON.parse(localStorage.getItem(DOING) ?? "{}");
  clearNote();
  return Date.now() - at < 10 * 60 * 1000 ? what : null;
}

async function askToTryAgain(what) {
  failed(`The browser closed the page while it was ${what}, probably because it ran out of memory. ` +
    "Closing other tabs can help, or try another browser, or a computer.");
  const button = $("try-again");
  button.hidden = false;
  await new Promise((resolve) => (button.onclick = resolve));
  button.hidden = true;
  animate();
  status("Getting ready…");
}

const FONT = { default: phone.matches ? 14 : 15, min: 8, max: 28 };

function fontSize() {
  const asked = linked("font", [FONT.min, FONT.max]) ?? Number(localStorage.getItem("fontSize"));
  return asked >= FONT.min && asked <= FONT.max ? asked : FONT.default;
}

function setUpFontSize(fit) {
  const show = () => {
    const size = term.options.fontSize;
    $("font-smaller").disabled = size <= FONT.min;
    $("font-larger").disabled = size >= FONT.max;
    for (const [id, word] of [["font-smaller", "Smaller"], ["font-larger", "Larger"]]) {
      setLabel($(id), `${word} terminal text (now ${size} px)`);
    }
  };
  const change = (by) => {
    const size = Math.min(FONT.max, Math.max(FONT.min, term.options.fontSize + by));
    term.options.fontSize = size;
    if (size === FONT.default) localStorage.removeItem("fontSize");
    else localStorage.setItem("fontSize", String(size));
    unlink("font");
    fit.fit(); // the same box holds more or fewer rows and columns now
    show();
    focusTerminal();
  };
  $("font-smaller").onclick = () => change(-1);
  $("font-larger").onclick = () => change(+1);
  show();
}

// "About this demo", and a short message at the bottom of the terminal.
// Opens on load until it has been closed once in this browser.
// Esc closes it (the browser does that for a modal dialog), as do the × and
// a click outside it. Its commands run in the terminal: at once if the
// machine is up, else as soon as it is.
let runCommand = null; // set once the terminal takes commands
let pending = null;
const isRun = (command) => command.startsWith("nextflow run ");
let showTask = () => {}; // opens a task where the server shows it, once the machine has started
let queue; // the runner in the terminal's corner (queue.js), set up with the page
let proxied = false; // whether sw.js answers for the kernel's workers (workerIsAnswered)
let compliance; // setUpCompliance()
let pluginReady = () => {}; // the menu of nf-ga4gh's versions, which waits for the machine (plugin.js)
let testsRef = "HEAD"; // the commit that its tests are from, once demo.json has said it
let examples; // setUpExamples()

function run(command) {
  // some browsers in apps have no service worker, which these need (sw.js)
  const needs = command.match(/\b(tcga|genome)\.nf\b/)?.[0];
  const { gone } = resolve(command);
  if (gone) return toast(`${gone} has been removed from the machine. The Files tab can put it back.`);
  if (needs && !proxied) return toast(`${needs} is not supported by this browser. ${WHY[needs]} It runs in Chrome and Edge.`, 6);
  // on phones, a workflow that is run from the Diagram tab is followed there
  if (command === COMPLIANCE) { // and so are the compliance tests, in their own view
    openView("tes");
    showTasksAs("compliance");
    compliance.asked();
  } else if (root.dataset.view !== "live" || !isRun(command)) showView("terminal");
  if (runCommand && examples.unsaved) examples.save().then(() => runCommand(command));
  else if (runCommand) runCommand(command);
  else {
    pending = command;
    if (waits()) start(); // it needs the machine
    else status();
  }
}

function setUpAbout() {
  const about = $("about");
  // the card's heading is the plugin's name and a link to it: the link opens the
  // repository, the rest of the line still folds the diagram away
  about.querySelector("summary .repo-link")?.addEventListener("click", (e) => e.stopPropagation());
  const open = () => {
    about.showModal();
    drawDiagram();
  };
  about.addEventListener("close", () => loading && !$("toast").hidden && showToast(true)); // it was under the guide
  $("about-open").onclick = open;
  about.addEventListener("close", focusTerminal);
  // the dialog element is only its backdrop and frame: its content is in .dialog-body
  about.addEventListener("click", (e) => {
    if (e.target === about) about.close();
  });
  for (const link of about.querySelectorAll("[data-cmd]")) {
    link.addEventListener("click", () => {
      about.close();
      run(link.dataset.cmd);
    });
  }
  for (const link of about.querySelectorAll("[data-show]")) {
    link.addEventListener("click", () => {
      const view = link.dataset.show;
      // after the listener above, which gives the terminal the focus
      about.addEventListener("close", () => $(`tab-${view}`).focus(), { once: true });
      about.close();
      openView(view);
    });
  }
  let drawn = false;
  // the diagram goes in inline, not as an <img>, so it follows the page's
  // theme rather than the system's; fetched the first time it is shown
  const drawDiagram = async () => {
    const box = $("diagram");
    if (drawn || !about.open || !$("how").open) return;
    drawn = true;
    try {
      await showDiagram(box, $("diagram-player"), $("diagram-back"));
    } catch {
      box.textContent = "The diagram could not be loaded.";
    }
  };
  $("how").addEventListener("toggle", drawDiagram);
  // Once closed, it doesn't open with the page again, but it does if an error closed it
  const seen = embedded || localStorage.getItem("about") === "skip";
  about.addEventListener("close", () => $("error").hidden && localStorage.setItem("about", "skip"));
  // the page has opened it already, before this script came, unless it was in doubt
  const shown = "shown" in about.dataset || seen || linkedExample();
  return () => (shown ? drawDiagram() : open());
}

// The Files tab. Like the guide's, its commands wait for the machine if they must.
// The code can be edited: a change is saved in the machine as it is made, and before a
// command runs. What is changed in the terminal shows here.
function setUpExamples() {
  const button = (icon, label, command, about, className = "") => {
    const b = document.createElement("button");
    b.type = "button";
    b.className = className;
    b.title = `${about} Types ${command}`;
    b.innerHTML = `<svg class="icon" aria-hidden="true"><use href="icons.svg#${icon}"/></svg>`;
    b.append(label);
    b.onclick = () => {
      run(command);
      focusTerminal();
    };
    return b;
  };
  const runners = new Map(); // file -> its Run buttons
  const editors = new Map(), unsaved = new Set();
  let saving = Promise.resolve(), soon;
  const save = () => (saving = saving.then(async () => {
    clearTimeout(soon);
    for (const file of connected() ? [...unsaved] : []) {
      unsaved.delete(file);
      try {
        await write(file, editors.get(file).text);
      } catch (err) {
        console.error(err);
        unsaved.add(file);
        toast(`Your change to ${file} could not be saved in the machine.`);
      }
    }
  }));
  // Each group is a section with a head of its own, as a source is on the DRS tab: its
  // name, where its files sit in the machine, and how many there are. A section can be
  // folded away; land() opens one that is folded before it goes to a file inside it.
  let last, files = null;
  const section = (name, where, id = groupId(name)) => {
    const group = document.createElement("li");
    group.className = "example-group";
    group.id = id;
    const fold = document.createElement("details");
    fold.className = "file-group";
    fold.open = true;
    const head = document.createElement("summary");
    const title = document.createElement("b"), at = document.createElement("span");
    title.textContent = name;
    at.className = "drs-where";
    at.textContent = where;
    head.append(title, at);
    fold.append(head);
    group.append(fold);
    $("examples-list").append(group);
    return fold;
  };
  // Their own files, above the ones that come with the demo (picked.js)
  const yours = section("Your files", "");
  for (const { file, about, group, client, project, run: main, then } of EXAMPLES) {
    if (group !== last) {
      last = group;
      const fold = section(group, "~/");
      const count = document.createElement("span");
      count.className = "count";
      count.textContent = String(EXAMPLES.filter((e) => e.group === group).length);
      fold.querySelector("summary").append(count);
      if (!files) { // over the first of them, for them all
        fold.append(Object.assign(document.createElement("p"), { className: "hint can-edit", innerHTML: "<b>You can edit every example.</b> Change the code, then press Run. Reload the page to start over." }));
      }
      files = document.createElement("ul");
      files.className = "file-list";
      fold.append(files);
    }
    const item = document.createElement("li");
    item.className = "example";
    const title = document.createElement("h4"), path = document.createElement("span");
    title.append(path);
    if (client) {
      const whose = Object.assign(document.createElement("span"), { className: "client", textContent: client });
      if (project) whose.dataset.project = project; // showVersions makes it a link
      title.append(whose);
    }
    title.id = `example-${file}`;
    const moved = Object.assign(document.createElement("p"), { className: "hint moved" });
    const buttons = document.createElement("div");
    buttons.className = "example-buttons";
    buttons.setAttribute("role", "group");
    buttons.setAttribute("aria-labelledby", title.id);
    const runs = [button("player-play", "Run", main.command, about, "primary")];
    if (then) runs.push(button("refresh", then.label, then.command, then.about));
    const code = editor(file, () => {
      unsaved.add(file);
      clearTimeout(soon);
      soon = setTimeout(save, 500);
    });
    editors.set(file, code);
    runners.set(file, runs);
    const back = Object.assign(document.createElement("button"), { type: "button", textContent: "Put it back" });
    back.onclick = () => {
      unsaved.add(file);
      save();
    };
    buttons.append(...runs, back, code.tools);
    firstText(file).then(code.first, (err) => {
      console.error(err);
      if (!code.ready) code.failed();
    });
    onMoved(() => {
      const at = whereIs(file);
      path.textContent = shortPath(at ?? `${HOME}/${file}`);
      path.title = at ?? "";
      item.classList.toggle("gone", !at);
      for (const b of runs) b.hidden = !at;
      back.hidden = Boolean(at);
      moved.textContent = !at ? "It has been removed from the machine." : nameOf(file) !== file ? `It was ${file}.` : "";
      moved.hidden = !moved.textContent;
    });
    const head = document.createElement("div"); // the file's name and what to do with it, in one strip
    head.className = "example-head";
    head.append(title, buttons, moved);
    item.append(head, code.box);
    files.append(item);
  }
  return {
    // for what this browser can't run: its code is still here to read
    turnOff(names) {
      for (const file of names) {
        for (const b of runners.get(file)) b.disabled = true;
        editors.get(file).box.previousElementSibling.append(Object.assign(document.createElement("p"), { className: "hint moved", textContent: `Not supported by this browser. ${WHY[file]} It runs in Chrome and Edge.` }));
      }
    },
    get unsaved() { return unsaved.size > 0; },
    save,
    put,
    // their own files and results, once main.js has them
    files(picked, results) {
      yours.append(uploadBox(picked), results.list());
      const where = yours.querySelector(".drs-where");
      picked.watch(() => { where.textContent = picked.fs.count ? `~/${picked.name}/` : ""; });
    },
    connect(exec) {
      connect(exec);
      return save();
    },
    // what the machine has now
    async look() {
      await saving;
      for (const [file, text] of await look()) if (!unsaved.has(file)) editors.get(file).text = text;
    },
    // opens the tab at one of them
    show(file) {
      openView("examples");
      land($(`example-${file}`));
    },
    // or at the head of a group of them
    showGroup(group) {
      openView("examples");
      land(document.getElementById(groupId(group)));
    },
  };
}

// Takes the Files tab to a card or to a group's heading. What it lands on says so
// for a moment: the list is long, and a jump alone leaves you hunting.
function land(el) {
  if (!el) return;
  for (let fold = el.closest("details"); fold; fold = fold.parentElement?.closest("details")) fold.open = true;
  const easy = !matchMedia("(prefers-reduced-motion: reduce)").matches;
  const card = el.closest(".example") ?? el;
  // near enough to follow with the eye, it glides; further than that it would be a
  // long slow ride, so it goes there at once and the ring says where it landed
  const view = $("examples-view").getBoundingClientRect();
  const far = Math.abs(el.getBoundingClientRect().top - view.top) > view.height * 1.5;
  const behavior = easy && !far ? "smooth" : "auto";
  // scrollIntoView would scroll the page around a frame too
  if (embedded) $("examples-view").scrollBy({ top: el.getBoundingClientRect().top - view.top, behavior });
  else el.scrollIntoView({ block: "start", behavior });
  card.classList.remove("landed");
  void card.offsetWidth; // so that a second visit plays it again
  card.classList.add("landed");
}

// `mark` is for messages that follow each other, as one is done: "going", "done" or "failed".
// They all have one width, so that the pill keeps its shape as they change.
function toast(text, seconds = 6, mark = "") {
  const el = $("toast");
  const from = !el.hidden && el.getBoundingClientRect();
  el.classList.remove("loading");
  el.classList.toggle("steady", Boolean(mark));
  if (mark) el.dataset.mark = mark;
  else delete el.dataset.mark;
  $("toast-text").children[0].textContent = text;
  $("toast-mark").setAttribute("href", `icons.svg#${mark === "failed" ? "x" : "check"}`);
  $("toast-text").children[1].textContent = "";
  showToast();
  // from one message's width to the next one's, without breaking the line on the way: one
  // that takes more than a line just comes up
  const to = el.getBoundingClientRect(), line = parseFloat(getComputedStyle(el).fontSize);
  if (from && $("toast-text").offsetHeight < 2 * line && !matchMedia("(prefers-reduced-motion: reduce)").matches) {
    const whiteSpace = "nowrap";
    el.animate([{ width: `${from.width}px`, whiteSpace }, { width: `${to.width}px`, whiteSpace }], { duration: 300, easing: "ease-out" });
  }
  toast.timer = setTimeout(hideToast, seconds * 1000);
}

// The TES server's own web dashboard in a frame, if it has one (Funnel does), through
// sw.js: the worker passes the dashboard's requests here, and this page fetches them
// from the server in the VM. The worker starts while the machine downloads; the frame
// opens once the machine is running (startDashboard). Without a service worker, as in the
// browsers inside some apps, dashboard.js does it. The list of tasks (task-list.js) is for
// a server without one.
let machineStarted;
const machine = new Promise((resolve) => (machineStarted = resolve));

// Whether sw.js answers for a worker made the way unkernel makes the kernel's: from a
// blob: URL. Chromium hands such a worker its page's service worker; Firefox does not,
// and the machine's requests then leave the page, where the hosts that need sw.js answer
// 404. Asked once, before the machine starts.
async function workerIsAnswered() {
  if (!navigator.serviceWorker?.controller) return false;
  const url = new URL("answers", location.href).href;
  const code = `fetch(${JSON.stringify(url)}).then((r) => r.text()).then((t) => postMessage(t), () => postMessage(""));`;
  const blob = URL.createObjectURL(new Blob([code], { type: "text/javascript" }));
  const worker = new Worker(blob);
  try {
    return await new Promise((done) => {
      const timer = setTimeout(() => done(false), 5_000);
      worker.onmessage = (e) => { clearTimeout(timer); done(e.data === "yes"); };
      worker.onerror = () => { clearTimeout(timer); done(false); };
    });
  } finally {
    worker.terminate();
    URL.revokeObjectURL(blob);
  }
}

// The service worker (sw.js): cross-origin isolation where the host doesn't
// send the headers for it, and the dashboard's requests. Resolves to whether
// it is running.
async function startWorker() {
  if (!("serviceWorker" in navigator)) return false;
  try {
    // its own updates may come from the browser's cache, which saves requests
    await navigator.serviceWorker.register("sw.js", { updateViaCache: "all" });
    const late = new Promise((_, fail) => setTimeout(() => fail(new Error("the service worker did not start")), 10_000));
    await Promise.race([navigator.serviceWorker.ready, late]);
    return true;
  } catch (err) {
    console.warn("No service worker:", err);
    return false;
  }
}

// Reloads the page if it isn't cross-origin isolated: the worker adds the
// headers once it runs, which it doesn't for a first visit or a forced reload.
// Returns true if the page is reloading. Gives up after three times in half a
// minute. That goes by the time, as an isolated page can't clear the list:
// browsers give it a session storage of its own.
const RELOADS = "isolationReloads";
const PAGES = "nf-ga4gh-page"; // the cache of sw.js
async function reloadForIsolation(worker) {
  if (crossOriginIsolated || !worker) return false;
  const recent = JSON.parse(sessionStorage.getItem(RELOADS) ?? "[]").filter((at) => Date.now() - at < 30_000);
  if (recent.length >= 3) return false;
  sessionStorage.setItem(RELOADS, JSON.stringify([...recent, Date.now()]));
  reloading();
  await handOver().catch(() => {}); // without it, the browser asks for them again
  location.reload();
  return true;
}

// Gives the page and its script, which the browser has just fetched, to sw.js for
// the reload, so that they aren't asked for twice. force-cache: no request, if the
// browser still has them.
async function handOver() {
  const script = document.querySelector("script[data-kept]")?.src;
  if (!script) return; // not from site.mjs
  const [page, code] = await Promise.all([location.href, script].map((url) => fetch(url, { cache: "force-cache" })));
  if (!page.ok || !code.ok) return;
  const pages = await caches.open(PAGES);
  await pages.put(script.split("?")[0], code);
  await pages.put("handed-over", page);
}

// Under an error: a button that starts the page afresh, without what the
// browser kept of it (its worker, and its download).
// Starts afresh, but keeps what has arrived if only the rest is missing.
function offerReload(keep = false) {
  const button = $("try-again");
  button.hidden = false;
  button.onclick = async () => {
    button.disabled = true;
    sessionStorage.removeItem(RELOADS);
    if (!keep) {
      const names = await globalThis.caches?.keys().catch(() => []) ?? [];
      for (const name of names) if (name === KEPT || name === PAGES || name.startsWith("nf-ga4gh-disk-")) await caches.delete(name).catch(() => {});
    }
    // only this page's: other sites can be on the same domain
    const worker = await navigator.serviceWorker?.getRegistration().catch(() => {});
    await worker?.unregister().catch(() => {});
    location.reload();
  };
}

const PAGE = Math.random().toString(36).slice(2); // this page's name, for sw.js to find it by
async function setUpDashboard(worker) {
  if (!(await worker)) return false;
  navigator.serviceWorker.addEventListener("message", async (event) => {
    if (event.data?.type === "funnel-who" && (event.data.name ?? PAGE) === PAGE) {
      const [port] = event.ports;
      await machine;
      port.postMessage("here");
    }
    if (event.data?.type !== "funnel-fetch") return;
    const { path, method, headers, body } = event.data;
    const port = event.ports[0];
    try {
      const vm = await machine;
      const res = await vm.fetch(new URL(tes.endpoint).origin + path, { method, headers, body });
      const bytes = await res.arrayBuffer();
      port.postMessage({ status: res.status, headers: [...res.headers], body: bytes }, [bytes]);
    } catch (err) {
      port.postMessage({ error: String(err?.message ?? err) });
    }
  });
  return true;
}

// What the TES tasks tab shows: the server's dashboard, or the compliance tests
// (compliance.js). A list of the tasks takes the place of a dashboard that isn't there.
function showTasksAs(as) {
  const at = { dashboard: "dashboard-box", list: "tasks-list", compliance: "compliance" };
  for (const button of $("tasks-as").querySelectorAll("[data-as]")) button.setAttribute("aria-pressed", String(button.dataset.as === as));
  for (const [name, id] of Object.entries(at)) $(id).hidden = name !== as;
  $("tes-credit").hidden = as === "compliance"; // it is of the test runner
  root.dataset.tasksAs = as;
  document.dispatchEvent(new Event("viewchange"));
}
function setUpTasksAs() {
  for (const button of $("tasks-as").querySelectorAll("[data-as]")) button.onclick = () => {
    unlink("tasks");
    showTasksAs(button.dataset.as);
  };
  showTasksAs(linked("tasks", ["compliance"]) ?? "dashboard");
}

// Returns the dashboard's frame, or null where there is only the list.
function startDashboard(has = Boolean(tes.dashboard)) {
  $("tasks-as").querySelector("[data-as=dashboard]").hidden = !has;
  $("tasks-as").querySelector("[data-as=list]").hidden = has;
  if (!has && root.dataset.tasksAs === "dashboard") showTasksAs("list");
  return has ? $("dashboard") : null;
}

// The way back from a task to where its link was: the view, as far down as it was, and the
// menu or the queue's panel, where they close with it. It is there until another view is.
const VIEWS = { terminal: "the terminal", drs: "DRS objects", live: "the diagram", examples: "Files", compliance: "Compliance" };
let goBack = null;
function placeNow(from) {
  const hidden = root.dataset.panel === "hidden" && !phone.matches, tab = $("tasks").dataset.view;
  const view = phone.matches ? root.dataset.view : tab, tests = view === "tes" && root.dataset.tasksAs === "compliance";
  if (hidden || (view === "tes" && !tests)) return null; // it covers nothing
  const box = $(`${view}-view`), down = box?.scrollTop ?? 0, menuDown = $("menu").scrollTop;
  const words = phone.matches && from === "menu" ? "the menu" : VIEWS[tests ? "compliance" : view];
  return { words, go() {
    const open = from && (phone.matches || !(from === "menu" ? $("menu") : document.querySelector(".runner-panel")).hidden);
    if (tests) showTasksAs("compliance");
    else showView(view);
    if (box) box.scrollTop = down;
    if (!open) return;
    setTimeout(() => { // after this tap, which is outside of them and would close them
      if (from === "queue") queue.open(true);
      if (from === "menu") $("menu").openAt(), $("menu").scrollTop = menuDown;
    });
  } };
}
function offerBack(place) {
  goBack = place;
  const button = $("go-back");
  button.hidden = !place;
  if (place) button.lastElementChild.textContent = `Back to ${place.words}`;
}
function setUpBack() {
  $("go-back").onclick = () => goBack?.go();
  document.addEventListener("viewchange", () => {
    if (goBack && (!shown("tes") || root.dataset.tasksAs === "compliance")) offerBack(null);
  });
}

// The setup that a link has (share.js), as far as it is not what a first visit has.
function setup() {
  const set = (value, first) => (value === first ? null : value);
  const width = root.style.getPropertyValue("--panel") && !phone.matches ? Math.round(100 * $("tasks").getBoundingClientRect().width / innerWidth) : null;
  return {
    tab: set($("tasks").dataset.view, TABS[0]),
    tasks: root.dataset.tasksAs === "compliance" ? "compliance" : null,
    panel: root.dataset.panel === "hidden" ? "hidden" : width || null,
    theme: set(root.dataset.theme, "dark"),
    font: set(term.options.fontSize, FONT.default),
  };
}
const linkedExample = () => EXAMPLES.find((e) => e.file === linked("run", EXAMPLES.map((x) => x.file)));
function setUpSharing() {
  const button = $("share-open"), copied = $("copied");
  let over;
  button.onclick = () => copyLink(setup(), () => {
    clearTimeout(over);
    setIcon(button, "check");
    copied.style.setProperty("--under", `${button.offsetLeft + button.offsetWidth / 2}px`);
    copied.textContent = "Copied!";
    over = setTimeout(() => {
      setIcon(button, "share");
      copied.textContent = "";
    }, 2000);
  });
}

// In a frame (embed.js): the button that starts the machine, and one for the page itself,
// as it is set up here. style.css shows them only there.
function setUpEmbedded() {
  $("start-demo").onclick = start;
  $("own-tab").onclick = () => window.open(linkTo(setup()), "_blank", "noopener");
}

async function main() {
  // iPhones zoom in on a text field with small text, as the examples' code is, and stay so.
  // This stops that, and not zooming by hand there, which it would elsewhere.
  if (/iPhone|iPad|iPod/.test(navigator.userAgent) || (navigator.platform === "MacIntel" && navigator.maxTouchPoints > 1)) {
    document.querySelector("meta[name=viewport]").content += ", maximum-scale=1";
  }
  setUpThemes();
  setUpPanel();
  setUpPanelTabs();
  setUpViews();
  setUpTasksAs();
  setUpBack();
  compliance = setUpCompliance($("compliance-results"), run, (test) => `https://github.com/ga4gh/openapi-test-runner/blob/${testsRef}/tests/${test}.yml`, () => {
    if (pending === COMPLIANCE) pending = null; // the machine hasn't started
    else if (queue.drop(COMPLIANCE)) { /* they were waiting for the terminal */ }
    else if (running?.startsWith(COMPLIANCE)) pty?.write("\x03"); // Ctrl-C
    else machine?.("pkill", ["-INT", "-f", "[c]ompliance_suite.cli"]).catch(console.debug); // started out of the page's sight
    document.dispatchEvent(new Event("viewchange")); // look again
  });
  const live = setUpLive($("live-view"), run, () => shown("live") && !covered() && !document.hidden, (count, running) => {
    for (const badge of [$("live-count"), $("live-badge")]) {
      badge.textContent = count;
      badge.title = `${count} new ${count === 1 ? "diagram" : "diagrams"}`;
      badge.hidden = !count;
      badge.classList.toggle("busy", running);
    }
  });
  document.addEventListener("viewchange", () => live.open().catch(console.debug));
  live.open().catch(console.debug);
  const openAbout = setUpAbout();
  examples = setUpExamples();
  onSee(examples.show); // every example's name, wherever it is offered, can show its code
  $("run-hello").onclick = () => run("nextflow run hello.nf");
  // the one command of the Commands tab that is used often enough to be on the bar
  $("list-tasks").onclick = () => run(`curl -s '${tes.endpoint.replace("http://", "")}/v1/tasks?view=MINIMAL' | jq`);
  onMoved(() => {
    $("run-hello").disabled = !whereIs("hello.nf");
    $("run-hello").querySelector(".label").textContent = `Run ${nameOf("hello.nf")}`;
  });
  const results = setUpResults((words) => toast(words, 4), (id, from) => showTask(id, from)); // the files that their runs make
  const drsChanged = setUpDrs({ box: $("drs-sources"), hint: $("drs-hint") }, run, results);
  const openStats = setUpStats($("stats"), () => live.last);
  let machine = null; // a way to run a command in it, once it is up
  let host = null; // the machine itself, for mounting their files

  // The files they upload (picked.js). Mounted once, when there are some: what is added or
  // removed later shows in the same place.
  const picked = {
    fs: new FilesFs(),
    name: PLACE, // in the home folder
    mounted: null, // a promise of it, once it is asked for
    waiting: false, // for the machine to start
    watchers: new Set(),
    watch(fn) {
      picked.watchers.add(fn);
      fn();
    },
    tell: () => picked.watchers.forEach((fn) => fn()),
    async add(folder = false) {
      const files = await askForFiles(folder);
      if (!files.length) return;
      picked.fs.add(files);
      picked.tell();
      await picked.show();
    },
    async show() {
      picked.waiting = !(host && machine);
      if (picked.waiting) return toast("Your files will be in the machine once it has started.");
      try {
        await (picked.mounted ??= picked.mount());
      } catch (err) {
        console.error(err);
        picked.mounted = null;
        return toast("The machine could not take the files. Try to upload them again.");
      }
      picked.tell();
      run(`ls -l ~/${picked.name}`);
    },
    async mount() {
      // a workflow may have made a ~/files of its own, which a mount would hide
      const { stdout, stderr, exitCode } = await machine("sh", ["-c",
        'cd "$1" && at=$2 n=2; while [ -e "$at" ]; do at=$2-$n n=$((n + 1)); done; mkdir "$at" && echo "$at"', "sh", HOME, PLACE]);
      if (exitCode) throw new Error(stderr);
      const name = stdout.trim();
      await host.mount(`${HOME}/${name}`, filesFs(picked.fs), { readOnly: true });
      picked.name = name;
    },
    clear() {
      picked.fs.clear();
      picked.waiting = false;
      picked.tell();
    },
  };
  // The runner's circle sits in the terminal's corner, with what runs, waits and has run
  examples.files(picked, results);
  queue = setUpQueue({ box: document.querySelector(".term-box"), run, show: (id) => showTask(id, "queue") });
  setUpMenu($("menu"), $("menu-open"), {
    run, code: examples.show, codeGroup: examples.showGroup, picked, results, say: (words) => toast(words, 2),
    away: () => (proxied ? [] : NEEDS_WORKER),
    why: (file) => ({ words: WHY[file], sources: SOURCES }),
    commands: () => {
      const host = tes.endpoint.replace("http://", "");
      return [
        { title: "List tasks", icon: "list-details", about: "What the TES server has been asked to run.", command: `curl -s '${host}/v1/tasks?view=MINIMAL' | jq` },
        { title: "The last task in full", icon: "file-text", about: "Its command, its inputs and what it wrote.", command: `curl -s '${host}/v1/tasks?view=FULL' | jq '.tasks[0]'` },
        { title: "What the TES server says it is", icon: "server", about: "The service-info every GA4GH server answers with.", command: `curl -s '${host}/v1/service-info' | jq` },
        { title: "What the DRS server says it is", icon: "database", about: "drs-lite, which publishes the files in ~/drs.", command: "curl -s localhost:5000/ga4gh/drs/v1/service-info | jq" },
        { title: "The objects drs-lite is serving", icon: "folder", about: "Each file in ~/drs is an object with an id.", command: "ls -R ~/drs" },
        { title: "What this machine has", icon: "cpu", about: "Its processors, its memory and its disk.", command: "nproc && free -h && df -h /" },
      ];
    },
  });
  writeReport = setUpReport([$("report-ask"), $("report-failure")], {
    stats: () => statsFor(() => live.last), failure: () => !$("error").hidden && $("error-text").textContent,
    versions: () => `nf-ga4gh demo: ${[...$("about-runs").querySelectorAll("li > span"), $("about-versions")].map((el) => el.innerText.replace(/\s+/g, " ")).join(". ")}`,
  });
  // A window stands over the button that opens it, on its own side of the page and with
  // its near edge over the button's, as the queue's panel stands over the queue's button
  const anchor = (bubble, button) => {
    const { left, right, top, bottom, width } = button.getBoundingClientRect();
    const middle = left + width / 2, onLeft = middle < innerWidth / 2, below = top < innerHeight / 2;
    bubble.dataset.side = onLeft ? "left" : "right";
    bubble.dataset.place = below ? "below" : "above";
    bubble.style.setProperty("--from", `${Math.round(below ? bottom : innerHeight - top)}px`);
    bubble.style.setProperty("--to", `${Math.round(onLeft ? left : innerWidth - right)}px`);
  };
  for (const button of document.querySelectorAll(".stats-open")) button.onclick = () => {
    $("about").close();
    anchor($("stats"), button);
    openStats();
    writeReport?.(); // the report's link is filled in while the window is open
  };
  $("stats").addEventListener("close", focusTerminal);
  const closed = closedWhile();
  if (closed) start(); // the page asks about that instead
  else openAbout();
  if (!waits()) animate();
  const worker = startWorker();
  const dashboardReady = setUpDashboard(worker);

  // The terminal shows once the machine has started; until then, the animation does.
  term = new Terminal({ fontSize: fontSize(), cursorBlink: false, disableStdin: true, convertEol: false, theme: terminalTheme(), minimumContrastRatio: CONTRAST });
  const fit = new FitAddon();
  term.loadAddon(fit);
  // links in the terminal open in a new tab (Funnel's localhost:8000 ones don't
  // lead anywhere outside the machine, so they are left alone)
  term.loadAddon(new WebLinksAddon((event, uri) => {
    if (!/^https?:\/\/(localhost|127\.0\.0\.1)[:/]/.test(uri)) window.open(uri, "_blank", "noopener");
  }));
  term.open($("terminal"));
  fit.fit();
  setUpFontSize(fit);
  setUpSharing();
  setUpEmbedded();
  setUpTouchScroll();
  // the terminal follows its box: the window, the splitter, the panel hidden or shown
  new ResizeObserver(() => fit.fit()).observe($("terminal"));

  let pty = null;
  let atPrompt = false;
  let folder = HOME, tail = ""; // the shell's folder, which its prompt has
  let running = null; // the command the page typed, while it runs: for how long it takes
  // The terminal starts empty, which says nothing about what it is for. Under its
  // first prompt it shows the block the diagram and the task list show when they
  // have nothing yet: a line, and the workflows, each one a click away. It goes as
  // soon as anything runs.
  function hint(on) {
    const box = $("term-start");
    if (!on) {
      box.hidden = true;
      lineUp();
      return;
    }
    if (!box.childElementCount) {
      const says = document.createElement("p"), row = document.createElement("div");
      says.innerHTML = "<b>Example workflows</b> Try one, or type a command of your own:";
      row.setAttribute("role", "group");
      row.setAttribute("aria-label", "Workflows to run");
      box.append(says, row);
      pills(row, EXAMPLES.filter((e) => e.run.command.startsWith("nextflow run ")), ({ run: { command } }) => {
        hint(false);
        run(command);
      });
    }
    box.hidden = false;
    // in the middle of what is under the bar, as the diagram's block is in the middle of
    // what is under its tabs, so that the two sit at the same height; but never over the
    // foot's own strip. On a tall window the
    // block keeps the height it shares with the diagram; on a short one it rises.
    lineUp();
  }
  // The three blocks that stand in for a view with nothing in it yet — the terminal's
  // examples, the task list's, the diagram's — start on one line, so moving between the
  // views does not move the eye. The line is where a block of --empty-block would sit in
  // the middle of the pane, unless that would push it past the end of the terminal's own
  // area, which stops above the foot: then they all rise by as much as it needs. The
  // pill never moves them, and stands under them.
  function lineUp() {
    const box = $("term-start"); // the panel's own view, whichever of them is up: they share a box
    const pane = document.querySelector("#tasks .view:not([hidden])")?.getBoundingClientRect();
    const area = $("terminal").getBoundingClientRect();
    if (!pane?.height || !area.height) return;
    const rem = parseFloat(getComputedStyle(document.documentElement).fontSize) || 16;
    const block = (parseFloat(getComputedStyle(document.documentElement).getPropertyValue("--empty-block")) || 19) * rem;
    const line = pane.top + Math.max(0, Math.round(Math.min((pane.height - block) / 2, area.bottom - pane.top - block)));
    if (!box.hidden) { // its own top is its middle: the block hangs from the line by half
      const under = box.offsetParent?.getBoundingClientRect(), half = box.getBoundingClientRect().height / 2;
      if (under) box.style.top = `${Math.round(Math.max(area.top + half, line + half) - under.top)}px`;
    }
    for (const el of [$("tasks-list")?.querySelector(".pick"), $("live-view")?.querySelector(".pick")]) {
      if (!el) continue;
      if (!el.matches(".middle, .flow-head[hidden] ~ *")) { // there is something in the view: it is at its top
        el.style.marginTop = el.style.marginBottom = "";
        continue;
      }
      const own = el.parentElement.getBoundingClientRect();
      if (!own.height) continue; // its view is not up: it is placed when it is
      const pad = parseFloat(getComputedStyle(el.parentElement).paddingTop) || 0; // the block starts under it
      el.style.marginTop = `${Math.max(0, Math.round(line - own.top - pad))}px`;
      el.style.marginBottom = "auto";
    }
  }
  // Both of those views build their block when they open, which is after the view
  // changed: it is placed again when it appears.
  for (const id of ["tasks-list", "live-view"]) {
    const where = $(id);
    if (!where) continue;
    let soon = 0;
    new MutationObserver(() => {
      cancelAnimationFrame(soon);
      soon = requestAnimationFrame(lineUp);
    }).observe(where, { childList: true, subtree: true });
  }
  placeHint = () => (!$("term-start").hidden ? hint(true) : lineUp());
  addEventListener("resize", () => placeHint?.());
  document.addEventListener("viewchange", () => requestAnimationFrame(lineUp));

  // A command typed by hand, kept as it is typed: the page knows the commands it sends
  // itself, and this is how it knows the rest, for the runner's history and its times.
  // The screen can't be read for it, since the machine's echo is behind the typing.
  let typed = "";
  const atTheLine = () => {
    const buffer = term?.buffer?.active;
    const row = buffer?.getLine(buffer.baseY + buffer.cursorY)?.translateToString(true).trimEnd() ?? "";
    const arrow = row.lastIndexOf("\u279c "); // the prompt is `\u279c <folder> `
    return (arrow < 0 ? "" : row.slice(arrow + 2).replace(/^\S+\s+/, "")).trim() || null;
  };
  const keep = (data) => {
    if (data === "\x7f" || data === "\b") typed = typed.slice(0, -1); // backspace
    else if (/^[^\x00-\x1f]+$/.test(data)) typed += data;
    else typed = ""; // Ctrl-C, Ctrl-U, the arrow keys and the history: it stops guessing
  };
  const send = (data, ours = false) => {
    if (data.includes("\r")) {
      // typed by hand: what was typed, or what the screen says where that is unknown
      if (!ours) running = typed.trim() || atTheLine();
      typed = "";
      hint(false);
      setTimeout(busy, 300); // unless the prompt is back by then
    } else if (!ours) keep(data);
    if (ctrl && data.length === 1) {
      data = String.fromCharCode(data.toUpperCase().charCodeAt(0) & 31);
      setCtrl(false);
    }
    pty?.write(data);
  };
  // The spinner in the terminal's corner: a command can be quiet for minutes (a first
  // `nextflow run` unpacks its plugins), and nothing else says that it is still going.
  let spinning = 0, spinFrom = 0;
  function spin(on) {
    if (on === Boolean(spinning)) return;
    if (!on) {
      clearInterval(spinning);
      spinning = 0;
      queue.ended(running, (performance.now() - spinFrom) / 1000);
      return;
    }
    spinFrom = performance.now();
    queue.started(running, running ? takesFor(running) : undefined); // seconds, where it is known
    spinning = setInterval(() => queue.tick(performance.now() - spinFrom), 90);
  }
  const busy = () => { // is a command running?
    if (atPrompt && running && spinning && !(running.startsWith(COMPLIANCE) && compliance.wasCut())) remember(running, (performance.now() - spinFrom) / 1000);
    root.toggleAttribute("data-busy", !atPrompt);
    spin(!atPrompt);
    if (atPrompt) clearNote();
    else note("running a command");
  };
  setUpKeyboard(send);

  const support = await checkSupport().catch(() => null);
  if (support && support.ok === false) {
    failed(`This browser can't run the demo (${support.problems?.join("; ") || "it is missing features"}). ` +
      "Update it (on an iPhone or iPad, update iOS), or try Chrome, Edge or Firefox on a computer.");
    return;
  }

  const info = JSON.parse(await fileText("demo.json"));
  testsRef = info.runnerRef ?? testsRef;
  Object.assign(tes, info.tes);
  showVersions(info);
  if (waits()) {
    $("start-size").textContent = `Downloads ${mib(info.compressedBytes)} MiB the first time, and more as it runs.`;
    await started();
    begins(); // for how long the start takes
    animate();
    status("Getting ready…");
  }
  // A frame is isolated only if the page around it is, so there a reload changes nothing
  if (embedded) await worker && await takenOver();
  else if (info.cpus > 1 && await reloadForIsolation(await worker)) return;
  // No isolation, as without service workers in the browsers that apps such as LinkedIn
  // open links in: a machine with one CPU doesn't need it.
  if (info.cpus > 1 && !crossOriginIsolated && info.fallback) {
    console.info("Not cross-origin isolated: starting the machine with one CPU, which is slower");
    Object.assign(info, info.fallback);
  }
  if (info.cpus > 1 && !crossOriginIsolated) {
    console.error("Not cross-origin isolated: serve the page with the COOP and COEP headers, or allow its service worker");
    failed("The page couldn't finish setting itself up. Try again, or if this is a private window, " +
      "open the page in a normal one (the demo needs a service worker, which some browsers block there).");
    offerReload();
    return;
  }

  machineIs(info.cpus, info.memoryMiB); // the debug window says what a failed start asked for
  proxied = await workerIsAnswered(); // before the machine: its network goes by this
  if (!proxied) {
    turnOff(NEEDS_WORKER);
    examples.turnOff(NEEDS_WORKER);
  }
  if (!proxied && navigator.serviceWorker?.controller) {
    console.info("The service worker does not answer for the page's workers: the machine asks GitHub itself, and tcga.nf is not offered");
  }

  if (closed) await askToTryAgain(closed);
  const example = linkedExample();
  unlink("run"); // once, not after every reload
  if (example) run(example.run.command);
  note("starting the machine");
  const kept = await openKept(info.snapshotParts, info.kernel);
  // The kernel is compiled before the machine is unpacked, while there is the most memory
  const kernel = compileKernel(info, kept);
  const compiled = kernel.catch(() => {}); // it is waited for below
  const snapshot = await download(info.snapshotParts, info, kept, compiled);
  mark("Downloaded and unpacked");
  status("Starting the machine…");
  progress(0.9);
  const vm = await createKernel({
    kernel: await kernel,
    distro: {
      kind: "http",
      url: new URL(info.disk, location.href).href,
      readOnly: true,
      sha256: info.distroSha256, // the snapshot knows the image by it
      ignoreValidator: true, // GitHub Pages' edge nodes disagree on ETags
    },
    memoryMiB: info.memoryMiB,
    cpus: info.cpus,
    restore: snapshot,
    net: network(proxied),
    // Several CPUs need a cross-origin isolated page. One doesn't, in a worker
    // either: patchUnkernel in site.mjs changes only the worker's code.
    worker: true,
    transferRestore: true,
    // unkernel compiles the machine's busiest code to WebAssembly as it runs.
    // That takes 70 MB while Nextflow runs, in WebKit, to save it 5% of the
    // time: phones do without.
    jit: !touch.matches,
    log: () => {},
  }).catch((err) => {
    throw Object.assign(new Error(`the machine did not start (${err.message})`, { cause: err }), { stage: err.stage });
  });
  mark("Machine started");
  // its memory is free sooner for the page that comes next
  window.addEventListener("pagehide", ({ persisted }) => persisted || vm.stop());
  machineStarted(vm);

  // The buttons and the About dialog's commands type into the shell, but only
  // at its prompt. So watch the output for the mark that ends it (prompt.sh). The
  // shell stays there while a line is typed and edited, until a new line. Where a
  // long one wraps, it sends \r\r\n, which isn't one.
  const PROMPT = "\x1b]133;B\x07";
  const NEW_LINE = /(?<!\r)\r\n/;
  const HALF = /\x1b(\](1(3(3(;B?)?)?)?)?)?$/; // of the mark: the rest is in the next chunk
  let prompted;
  const prompt = new Promise((resolve) => (prompted = resolve));
  let echoed = null; // gets the output while `enter` types a command
  let entered = null; // called at the next new line, while `enter` waits for one
  const plain = (text) => text.replace(/\x1b\][^\x07\x1b]*(\x07|\x1b\\)|\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b./g, "");

  // One shell at a time in the terminal. When it ends (`exit` or Ctrl-D),
  // a new one starts in its place: the machine, Funnel and the files stay
  // as they are. Shells that keep ending at once stop the loop.
  let prompts = 0; // how many times the prompt has shown
  let quickExits = 0;
  async function startShell() {
    const started = performance.now();
    const shell = await vm.spawn(undefined, undefined, { cols: term.cols, rows: term.rows });
    pty = shell;
    atPrompt = false;
    const decoder = new TextDecoder();
    let half = "";
    shell.output.pipeTo(new WritableStream({
      write: (chunk) => {
        term.write(chunk);
        const raw = half + decoder.decode(chunk, { stream: true });
        half = HALF.exec(raw)?.[0] ?? "";
        const text = plain(raw);
        if (echoed) return echoed(text);
        if (text.includes("\n")) entered?.();
        const mark = raw.lastIndexOf(PROMPT);
        tail = (tail + raw).slice(-400);
        // only ~ is sure: of another folder it has the name alone
        if (tail.includes(PROMPT)) folder = /➜ ~ $/.test(plain(tail.slice(0, tail.lastIndexOf(PROMPT)))) ? HOME : null;
        if (NEW_LINE.test(raw.slice(mark + 1))) atPrompt = false;
        else if (mark >= 0) {
          atPrompt = true;
          prompts++;
          prompted();
          busy();
          const next = queue.take();
          if (next !== null) type(next);
          else {
            live.idle();
            if (prompts === 1) hint(true); // an empty terminal says what to type
          }
        }
      },
    })).catch(() => {});
    shell.ended.then(
      (end) => shellEnded(end, performance.now() - started),
      (err) => shellEnded({ type: "lost", err }, performance.now() - started),
    );
  }
  function shellEnded(end, lifetime) {
    if (pty === null) return;
    pty = null;
    atPrompt = false;
    const dim = (text) => term.write(`\r\n\x1b[2m${text}\x1b[0m\r\n`);
    if (end.type === "lost") {
      // The connection or the machine is gone: a new shell would fail too.
      dim("The shell lost its connection to the machine. Reload the page to start again.");
      return;
    }
    quickExits = lifetime < 2000 ? quickExits + 1 : 0;
    if (quickExits >= 3) {
      dim("The shell keeps ending as it starts. Press Enter to try again.");
      const once = term.onData((data) => {
        if (data !== "\r") return;
        once.dispose();
        quickExits = 0;
        startShell().catch(shellFailed);
      });
      return;
    }
    const how = end.type === "exit" ? `exited (${end.code})` : `ended by signal ${end.signal}`;
    dim(`The shell ${how}. Starting a new one…`);
    startShell().catch(shellFailed);
  }
  function shellFailed(err) {
    console.error(err);
    term.write(`\r\n\x1b[31mCould not start a new shell: ${err.message ?? err}. Reload the page to start again.\x1b[0m\r\n`);
  }
  term.onData(send);
  term.onResize(({ cols, rows }) => pty?.resize(cols, rows));
  await examples.put(vm.exec.bind(vm)).catch(console.error);
  await startShell();

  await Promise.race([prompt, new Promise((resolve) => setTimeout(resolve, 5000))]);

  // The machine is up: the terminal comes to life.
  mark("Ready for commands");
  noteStart();
  clearNote();
  $("loading").hidden = true;
  $("terminal").classList.remove("waiting");
  term.options.disableStdin = false;
  term.options.cursorBlink = true;
  $("stop").disabled = false;
  progress(1);
  loading?.stop();
  loading = null;
  if (!pending) toast.timer = setTimeout(hideToast, 300); // once it has filled up
  focusTerminal();

  function type(command) {
    focusTerminal();
    const { line } = resolve(command, folder);
    if (!atPrompt) {
      queue.add(line); // the runner's circle counts it, and its panel has it
      return;
    }
    atPrompt = false;
    hideToast();
    running = line;
    if (isRun(line)) live.starting(line);
    enter(line);
  }
  // The shell drops some or all of what arrives as it takes the terminal back,
  // around its prompt. So press Enter only once the whole line shows, and if
  // it doesn't, clear it (Ctrl-E, Ctrl-U) and type it again. That also clears what
  // someone has typed there before. Enter can be dropped too:
  // press it until the shell goes to a new line.
  async function enter(line) {
    const bare = (text) => text.replace(/[\s\x00-\x1f]/g, ""); // however the terminal wraps it
    for (let i = 0; i < 5; i++) {
      let shown = "";
      const whole = await new Promise((resolve) => {
        setTimeout(() => resolve(false), 1000);
        echoed = (text) => {
          shown += bare(text);
          if (shown.includes(bare(line))) resolve(true);
        };
        pty?.write("\x05\x15" + line);
      });
      if (whole) break;
    }
    echoed = null;
    for (let i = 0; i < 5; i++) {
      const taken = new Promise((resolve) => {
        entered = () => resolve(true);
        setTimeout(() => resolve(false), 1000);
      });
      send("\r", true);
      if (await taken) break;
    }
    entered = null;
  }
  machine = vm.exec.bind(vm);
  host = vm;
  pluginReady(vm.exec.bind(vm));
  await examples.connect(vm.exec.bind(vm));
  results.connect(vm.exec.bind(vm), async () => (await (await vm.fetch(`${tes.endpoint}/v1/tasks?view=FULL`)).json()).tasks ?? []);
  await results.look().catch(console.warn); // what there is before anything runs
  runCommand = type;
  if (pending) type(pending);
  if (picked.waiting) picked.show();
  $("stop").onclick = () => {
    pty?.write("\x03"); // Ctrl-C
    focusTerminal();
  };

  // The TES side: the server's dashboard, and a list of what its API reports.
  const showTasks = setUpTasks($("tasks-list"), async (path) => {
    const res = await vm.fetch(tes.endpoint + path);
    if (!res.ok) throw new Error(`${path}: ${res.status}`);
    return res.json();
  }, run);
  let dashboard = startDashboard();
  const direct = await dashboardReady ? null : setUpDirectDashboard($("dashboard"), vm, tes.endpoint);
  let opened = false;
  // Beside this page, in the worker's scope, whatever the frame's address is just then: the
  // dashboard takes the site's folder off it as it starts (underBase in sw.js)
  const inFrame = (path) => {
    const url = new URL("tasks", location.href), base = url.pathname.slice(0, -"tasks".length);
    let now;
    try { now = dashboard.contentWindow.location; now = now.pathname + now.search; } catch { now = ""; } // a page of the browser's own
    const at = path ?? /^\/((tasks|nodes|service-info)\b.*)/.exec(now.startsWith(base) ? now.slice(base.length - 1) : now)?.[1] ?? "tasks";
    const to = new URL(at, url);
    to.searchParams.set("demo", PAGE);
    return to.href;
  };
  const wait = $("dashboard-wait"), again = $("dashboard-again");
  const drawn = () => {
    try { return Boolean(dashboard.contentDocument?.getElementById("root")?.firstChild); } catch { return false; }
  };
  // Says that it is loading until it is drawn, tries again by itself, and then offers to
  let watching;
  const watch = (path, tries = 1) => {
    clearInterval(watching);
    const since = Date.now();
    watching = setInterval(() => {
      const late = Date.now() - since > 10_000;
      if (!dashboard || drawn()) wait.hidden = true;
      else if (!late) return void (wait.hidden = Date.now() - since < 300); // most are drawn by then
      else if (tries < 3) return openDashboard(path, tries + 1);
      else {
        wait.hidden = again.hidden = false;
        wait.firstElementChild.textContent = "The dashboard did not load.";
      }
      clearInterval(watching);
    }, 100);
  };
  const openDashboard = (path, tries) => {
    wait.firstElementChild.textContent = "Loading the dashboard…";
    again.hidden = true;
    if (!direct) opened ? dashboard.contentWindow.location.replace(inFrame(path)) : (dashboard.src = inFrame(path));
    else direct(path).catch((err) => {
      console.warn("No dashboard:", err);
      dashboard = startDashboard(false);
    });
    opened = true;
    watch(path, tries);
  };
  again.onclick = () => openDashboard();
  let seen = "";
  let reloaded = 0;
  let current = ""; // the tasks and their states
  // The dashboard loads when it is first looked at, and doesn't refresh
  // itself: reload it when a task has changed, at most every 2 seconds.
  // room at its end for the version, which is over it (#tes-credit)
  dashboard?.addEventListener("load", () => {
    const style = dashboard.contentDocument?.createElement("style");
    if (!style) return;
    style.textContent = "main::after { content: ''; display: block; flex: none; height: 2rem; }";
    dashboard.contentDocument.head.append(style);
  });
  const showDashboard = () => {
    if (!dashboard || !shown("tes") || $("dashboard-box").hidden) return;
    if (opened && (current === seen || Date.now() - reloaded <= 2000)) return;
    openDashboard();
    seen = current;
    reloaded = Date.now();
  };
  document.addEventListener("viewchange", showDashboard);
  showDashboard();
  // A task, or all of them, from a link on a view, or in the queue's panel or the menu
  // (`from`), which stay open where there is room for them beside it
  showTask = (id, from) => {
    const back = placeNow(from);
    $("menu").stays = !phone.matches;
    unlink("tasks");
    if (dashboard) {
      openDashboard(id ? `tasks/${encodeURIComponent(id)}` : "tasks");
      seen = current;
      reloaded = Date.now();
    }
    showTasksAs(dashboard ? "dashboard" : "list");
    openView("tes");
    if (!dashboard && id) showTasks.open(id);
    $("menu").stays = false;
    offerBack(back);
  };
  const poll = async () => {
    try {
      const res = await vm.fetch(`${tes.endpoint}/v1/tasks?view=BASIC`);
      if (res.ok) {
        const tasks = (await res.json()).tasks ?? [];
        showTasks(tasks);
        queue.tasks(tasks);
        current = tasks.map((t) => `${t.id}:${t.state}`).join();
        const badge = $("tes-badge");
        badge.textContent = tasks.length;
        badge.hidden = !tasks.length;
        badge.classList.toggle("busy", tasks.some(busy));
        showDashboard();
      }
    } catch {
      // the server is busy or restarting; try again on the next tick.
    }
    setTimeout(poll, 1000);
  };
  poll();

  // The DRS side: what drs-lite serves, every 2 seconds.
  let drsSeen = null;
  const pollDrs = async () => {
    try {
      const res = await vm.fetch("http://localhost:5000/ga4gh/drs/v1/objects");
      if (res.ok) {
        const objects = (await res.json()).objects ?? [], now = drsChanged(objects);
        if (now) drsSeen = now;
        for (const badge of [$("drs-count"), $("drs-badge")]) {
          badge.textContent = objects.length;
          badge.hidden = false;
        }
      }
    } catch {
      // drs-lite is busy; try again on the next tick.
    }
    setTimeout(pollDrs, 2000);
  };
  pollDrs();

  // The diagram of the last run, while it is looked at: every second during a
  // run, else when it comes into view, a task has changed or a command has ended.
  // Out of sight, when a run has sent its first task, for the badge on the tab, and
  // after it, for the list of earlier ones: the next may publish the same objects again.
  let drew = null;
  let drawing = false;
  const drawLive = async () => {
    const now = `${current} ${drsSeen} ${prompts}`;
    const running = root.hasAttribute("data-busy");
    if (drawing || (shown("live") ? !running && live.over && drew === now : (running && !live.over) || document.hidden || drew === now || !current)) return;
    drawing = true;
    try {
      const get = async (url) => (await vm.fetch(url)).json();
      const [tasks, drs] = await Promise.all([
        get(`${tes.endpoint}/v1/tasks?view=FULL`), get("http://localhost:5000/ga4gh/drs/v1/objects")]);
      await live.update(tasks.tasks ?? [], drs.objects ?? [], async (command) => (await vm.exec("sh", ["-c", command])).stdout);
      drew = now;
    } catch (err) {
      console.debug("diagram:", err); // busy; try again on the next tick
    }
    drawing = false;
  };
  setInterval(drawLive, 1000);
  document.addEventListener("viewchange", () => {
    drew = null;
    drawLive();
  });
  drawLive();

  // The examples, when a command has ended, which may have changed or moved one, and
  // while one runs, such as an editor, every 3 seconds if they are looked at
  let read = null, reading = false, readAt = 0;
  const readExamples = async () => {
    const running = root.hasAttribute("data-busy");
    if (reading || document.hidden || (running ? !shown("examples") || performance.now() - readAt < 3000 : read === prompts)) return;
    reading = true;
    try {
      const now = prompts;
      await examples.look();
      read = running ? null : now;
      readAt = performance.now();
    } catch (err) {
      console.debug("examples:", err); // busy; try again on the next tick
    }
    reading = false;
  };
  setInterval(readExamples, 1000);
  readExamples();

  // The files that runs have made, when a command has ended
  let listed = null, listing = false;
  const listResults = async () => {
    if (listing || document.hidden || root.hasAttribute("data-busy") || listed === prompts) return;
    listing = true;
    try {
      const now = prompts;
      await results.look();
      listed = now;
    } catch (err) {
      console.debug("results:", err); // busy; try again on the next tick
    }
    listing = false;
  };
  setInterval(listResults, 1000);

  // The compliance tests, while they are looked at: every second while a command
  // runs, else when they come into view or a command has ended
  let checked = null, checking = false;
  const checkCompliance = async () => {
    const running = root.hasAttribute("data-busy");
    if (checking || document.hidden || !shown("tes") || root.dataset.tasksAs !== "compliance" || (checked === prompts && !running)) return;
    checking = true;
    try {
      const now = prompts;
      await compliance.look(async (command) => (await vm.exec("sh", ["-c", command])).stdout, running);
      checked = running ? null : now;
    } catch (err) {
      console.debug("compliance:", err); // busy; try again on the next tick
    }
    checking = false;
  };
  setInterval(checkCompliance, 1000);
  document.addEventListener("viewchange", () => {
    checked = null;
    checkCompliance();
  });
  checkCompliance();
  window.demo = { vm, term, get pty() { return pty; } };
}

main().catch((err) => {
  console.error(err);
  clearNote(); // it failed, but the browser didn't close the page
  const memory = outOfMemory(err);
  failed(memory ? "The browser ran out of memory while starting the machine. Close any other tabs with this demo, then try again. " +
    "If that doesn't help, quit the browser and open it again, or try another one." : `Something went wrong: ${err.message}`);
  offerReload(err.download || memory);
});

// The About dialog's footer: what the machine runs, and the commit the page is from
// (both in demo.json, from versions.mjs). Snapshots built before it have neither.
// What the machine runs, and whose it is, wherever the page shows it
function showVersions(info) {
  const all = projects(info), { plugins = [], nfGa4gh: installed } = info;
  const list = (some) => {
    $("about-runs").replaceChildren(...credits(Object.values(some)));
    for (const el of document.querySelectorAll("[data-project]")) el.replaceChildren(link(some[el.dataset.project].home, named(some[el.dataset.project])));
  };
  $("tes-credit").firstChild.append(...line([all.tes]), " · ", link(all.tes.home, "Website"));
  if (plugins.length > 1) {
    const box = document.createElement("span");
    box.className = "plugin";
    $("runs").firstChild.append(...line([all.nextflow]), " · ", box);
    pluginReady = setUpPlugin(box, { plugins, installed, say: toast,
      shown: (version) => list(version === installed ? all : projects({ ...info, nfGa4gh: version, plugin: version })) });
  } else {
    $("runs").firstChild.append(...line([all.nextflow, all["nf-ga4gh"]]));
    list(all);
  }

  const c = info.commit;
  if (c) {
    const date = new Date(c.date).toLocaleDateString(undefined, { year: "numeric", month: "short", day: "numeric" });
    const sha = document.createElement("code");
    sha.textContent = c.sha.slice(0, 7);
    const shaLink = link(c.url, "");
    shaLink.append(sha);
    $("about-updated").append("Last updated on ", link(c.url, date), " (", shaLink, c.dirty ? ", with local changes)" : ")");
  }
}
