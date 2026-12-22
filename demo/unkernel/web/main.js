// Restores the saved demo machine in this tab and connects a terminal to it.
import { checkSupport, createKernel, decodeSnapshot } from "./unkernel/web.mjs";
import { Terminal } from "./xterm/xterm.mjs";
import { FitAddon } from "./xterm/addon-fit.mjs";
import { WebLinksAddon } from "./xterm/addon-web-links.mjs";

const $ = (id) => document.getElementById(id);

function status(text, { error = false } = {}) {
  $("status-text").textContent = text;
  $("status").classList.toggle("error", error);
  $("about-status").textContent = text; // the About dialog may be over it
}

function progress(fraction) {
  const bar = $("progress");
  bar.hidden = fraction == null;
  if (fraction != null) bar.value = fraction;
}

const mib = (n) => (n / 2 ** 20).toFixed(0);

// Download the snapshot's parts, a few at a time, and decompress each one in a
// worker as soon as it arrives. Returns the snapshot, uncompressed.
async function download(parts, label, { snapshotBytes, compressedBytes }) {
  const out = new Uint8Array(snapshotBytes);
  const workers = Array.from({ length: Math.min(4, navigator.hardwareConcurrency || 1) },
    () => new Worker(new URL("unzstd.js", import.meta.url), { type: "module" }));
  let got = 0;
  let next = 0;
  const show = () => {
    progress(got / compressedBytes);
    status(`${label}: ${mib(got)} of ${mib(compressedBytes)} MiB`);
  };
  const fetchPart = async (part) => {
    const res = await fetch(part.file);
    if (!res.ok) throw new Error(`${part.file}: ${res.status} ${res.statusText}`);
    const bytes = new Uint8Array(part.size);
    let at = 0;
    for (const reader = res.body.getReader(); ;) {
      const { done, value } = await reader.read();
      if (done) break;
      bytes.set(value, at);
      at += value.byteLength;
      got += value.byteLength;
      show();
    }
    if (at !== part.size) throw new Error(`${part.file}: got ${at} of ${part.size} bytes`);
    return bytes;
  };
  // Each worker decompresses one part at a time, in the order they arrive.
  const queues = workers.map(() => Promise.resolve());
  let turn = 0;
  const unzstd = (part, bytes) => {
    const i = turn++ % workers.length;
    const worker = workers[i];
    queues[i] = queues[i].then(() => new Promise((resolve, reject) => {
      worker.onmessage = ({ data }) => (data.error ? reject(new Error(`${part.file}: ${data.error}`)) : resolve(data.out));
      worker.onerror = (e) => reject(new Error(`${part.file}: ${e.message}`));
      worker.postMessage({ bytes, size: part.bytes }, [bytes.buffer]);
    })).then((data) => out.set(data, part.offset));
    return queues[i];
  };
  // Four parts download at once; each is decompressed while the next ones download.
  const lane = async () => {
    const decoded = [];
    while (next < parts.length) {
      const part = parts[next++];
      decoded.push(unzstd(part, await fetchPart(part)));
    }
    await Promise.all(decoded);
  };
  try {
    await Promise.all([lane(), lane(), lane(), lane()]);
  } finally {
    workers.forEach((w) => w.terminate());
  }
  return out;
}

// The machine was saved with a network device, so a restore needs one. This
// one points at a Wisp proxy that is never there: the demo has no network.
const offline = { kind: "net", backend: { kind: "wisp", servers: "wss://127.0.0.1:9/" } };

function showTasks(tasks) {
  const body = $("tasks-body");
  body.replaceChildren();
  if (!tasks.length) {
    const row = body.insertRow();
    const cell = row.insertCell();
    cell.colSpan = 3;
    cell.textContent = "No tasks yet";
    return;
  }
  for (const t of tasks) {
    const row = body.insertRow();
    row.insertCell().textContent = t.id.slice(-8);
    row.insertCell().textContent = t.name ?? "";
    const state = row.insertCell();
    state.textContent = t.state ?? "UNKNOWN";
    state.className = `state-${t.state}`;
  }
}

// The light and dark toggle: the page's colours, and the terminal's to match.
// It shows a sun on the dark theme (click for light) and a moon on the light.
let term; // the terminal, once it exists

function terminalTheme() {
  const css = getComputedStyle(document.documentElement);
  const v = (name) => css.getPropertyValue(name).trim();
  return { background: v("--term"), foreground: v("--term-fg"), cursor: v("--term-fg") };
}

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
    show();
    if (term) term.options.theme = terminalTheme();
  };
}

// Hiding and resizing the dashboard panel; the page remembers both.
function setUpPanel() {
  const root = document.documentElement;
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
    show();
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
  };
  const saved = Number(localStorage.getItem("panelWidth"));
  if (saved) root.style.setProperty("--panel", `${saved}px`);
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

// The terminal's text size: 15 px to start with, 10 to 28 with the buttons
// (or ?font=N in the URL); the page remembers it.
// The panel's two views: Funnel's TES tasks, and the DRS objects drs-lite serves.
function setUpPanelTabs() {
  const tabs = [$("tab-tes"), $("tab-drs")];
  const select = (tab, focus = false) => {
    for (const t of tabs) {
      const on = t === tab;
      t.setAttribute("aria-selected", on);
      t.tabIndex = on ? 0 : -1;
      $(t.getAttribute("aria-controls")).hidden = !on;
    }
    $("tasks").dataset.view = tab === tabs[1] ? "drs" : "tes";
    localStorage.setItem("panelTab", $("tasks").dataset.view);
    if (focus) tab.focus();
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
  select(localStorage.getItem("panelTab") === "drs" ? tabs[1] : tabs[0]);
}

const human = (n) => n < 1024 ? `${n} B` : n < 2 ** 20 ? `${(n / 1024).toFixed(1)} KiB` : `${(n / 2 ** 20).toFixed(1)} MiB`;
let drsSeen = null; // the object ids last shown; null before the first look

function showDrsObjects(objects) {
  const body = $("drs-body");
  const now = objects.map((o) => `${o.id}:${o.checksums?.[0]?.checksum}`);
  if (drsSeen && now.join() === drsSeen.join()) return; // nothing changed
  body.replaceChildren();
  if (!objects.length) {
    const cell = body.insertRow().insertCell();
    cell.colSpan = 3;
    cell.textContent = "No objects: ~/drs is empty.";
  }
  objects.forEach((o, i) => {
    const row = body.insertRow();
    if (drsSeen && !drsSeen.includes(now[i])) {
      row.className = "fresh";
      row.onanimationend = () => row.classList.remove("fresh"); // once, not on every return to the tab
    }
    const link = document.createElement("button");
    link.type = "button";
    link.className = "object";
    link.textContent = o.id;
    link.title = `${o.self_uri}: fetch it over the DRS API`;
    link.onclick = () => run(`curl -s localhost:5000/ga4gh/drs/v1/objects/${o.id} | jq`);
    row.insertCell().append(link);
    row.insertCell().textContent = human(o.size);
    const sum = o.checksums?.find((c) => c.type === "sha-256")?.checksum ?? "";
    const cell = row.insertCell();
    cell.textContent = sum.slice(0, 12);
    cell.title = sum;
  });
  $("drs-count").textContent = objects.length;
  $("drs-count").hidden = false;
  drsSeen = now;
}

const FONT = { default: 15, min: 10, max: 28 };

function fontSize() {
  const asked = Number(new URLSearchParams(location.search).get("font") || localStorage.getItem("fontSize"));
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
    fit.fit(); // the same box holds more or fewer rows and columns now
    show();
    term.focus();
  };
  $("font-smaller").onclick = () => change(-1);
  $("font-larger").onclick = () => change(+1);
  show();
}

// "About this demo", and a short message at the bottom of the terminal.
// Opens on load unless "Don't show this when the page opens" was ticked.
// Esc closes it (the browser does that for a modal dialog), as do the × and
// a click outside it. Its commands run in the terminal: at once if the
// machine is up, else as soon as it is.
let runCommand = null; // set once the terminal takes commands
let pending = null;

function run(command) {
  if (runCommand) runCommand(command);
  else {
    pending = command;
    toast(`“${command}” will run as soon as the machine has started.`, 4);
  }
}

function setUpAbout() {
  const about = $("about");
  const skip = $("about-skip");
  $("about-open").onclick = () => about.showModal();
  about.addEventListener("close", () => term?.focus());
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
  // the diagram goes in inline, not as an <img>, so it follows the page's
  // theme rather than the system's; fetched the first time it is shown
  $("how").addEventListener("toggle", async () => {
    const box = $("diagram");
    if (!$("how").open || box.childElementCount) return;
    try {
      const res = await fetch("architecture.svg");
      if (!res.ok) throw new Error(res.statusText);
      box.innerHTML = await res.text();
      const svg = box.querySelector("svg");
      svg.removeAttribute("width");
      svg.removeAttribute("height");
    } catch {
      box.textContent = "The diagram could not be loaded.";
    }
  });
  skip.checked = localStorage.getItem("about") === "skip";
  skip.onchange = () => {
    if (skip.checked) localStorage.setItem("about", "skip");
    else localStorage.removeItem("about");
  };
  if (!skip.checked) about.showModal();
}

function toast(text, seconds = 6) {
  const el = $("toast");
  el.textContent = text;
  el.hidden = false;
  el.classList.remove("fading");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => {
    el.classList.add("fading");
    toast.timer = setTimeout(() => (el.hidden = true), 400);
  }, seconds * 1000);
}

// Funnel's web dashboard in a frame, through sw.js: the worker passes the
// dashboard's requests here, and this page fetches them from Funnel in the VM.
// The worker starts while the machine downloads; the frame opens once the
// machine is running (startDashboard). Where there are no service workers
// (Firefox in a private window, for one), or the page is not at the root of its
// site, a table of tasks stands in.
let machineStarted;
const machine = new Promise((resolve) => (machineStarted = resolve));

// The service worker (sw.js): cross-origin isolation where the host doesn't
// send the headers for it, and the dashboard's requests. Resolves to whether
// it is running.
async function startWorker() {
  if (!("serviceWorker" in navigator)) return false;
  try {
    await navigator.serviceWorker.register("sw.js");
    const late = new Promise((_, fail) => setTimeout(() => fail(new Error("the service worker did not start")), 5000));
    await Promise.race([navigator.serviceWorker.ready, late]);
    return true;
  } catch (err) {
    console.warn("No service worker:", err);
    return false;
  }
}

// Reloads the page once, the first time the worker runs, if the page isn't
// cross-origin isolated yet: the worker adds the headers from then on.
// Returns true if the page is reloading.
function reloadForIsolation(worker) {
  if (crossOriginIsolated) {
    sessionStorage.removeItem("isolationReload");
    return false;
  }
  if (!worker || sessionStorage.getItem("isolationReload")) return false;
  sessionStorage.setItem("isolationReload", "1");
  location.reload();
  return true;
}

async function setUpDashboard(worker) {
  // the dashboard asks for /static/… and /v1/…: the page must be at the root
  if (!(await worker) || new URL("sw.js", location.href).pathname !== "/sw.js") return false;
  navigator.serviceWorker.addEventListener("message", async (event) => {
    if (event.data?.type !== "funnel-fetch") return;
    const { path, method, headers, body } = event.data;
    const port = event.ports[0];
    try {
      const vm = await machine;
      const res = await vm.fetch("http://localhost:8000" + path, { method, headers, body });
      const bytes = await res.arrayBuffer();
      port.postMessage({ status: res.status, headers: [...res.headers], body: bytes }, [bytes]);
    } catch (err) {
      port.postMessage({ error: String(err?.message ?? err) });
    }
  });
  return true;
}

// Returns the dashboard's frame, or null where the table stands in.
async function startDashboard(ready) {
  if (!(await ready)) {
    $("dashboard-box").hidden = true;
    $("tasks-table").hidden = false;
    return null;
  }
  const frame = $("dashboard");
  frame.src = "/tasks";
  $("dashboard-wait").hidden = true;
  $("dashboard-tab").hidden = false;
  return frame;
}

async function main() {
  setUpThemes();
  setUpPanel();
  setUpPanelTabs();
  setUpAbout();
  const worker = startWorker();
  const dashboardReady = setUpDashboard(worker);

  // The terminal shows at once, greyed out, with the download's progress over it.
  term = new Terminal({ fontSize: fontSize(), cursorBlink: false, disableStdin: true, convertEol: false, theme: terminalTheme() });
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
  // the terminal follows its box: the window, the splitter, the panel hidden or shown
  new ResizeObserver(() => fit.fit()).observe($("terminal"));

  const support = await checkSupport().catch(() => null);
  if (support && support.ok === false) {
    status(`This browser can't run the demo: ${support.reasons?.join("; ") ?? "missing features"}. ` +
      "Try a recent Chrome, Edge or Firefox on a desktop.", { error: true });
    return;
  }

  const info = await (await fetch("demo.json")).json();
  showVersions(info);
  if (info.cpus > 1 && reloadForIsolation(await worker)) {
    status("Setting up the page…");
    return;
  }
  if (info.cpus > 1 && !crossOriginIsolated) {
    status(`The machine's ${info.cpus} CPUs need this page to be cross-origin isolated: serve it with ` +
      "the COOP and COEP headers, or allow its service worker (some browsers block them in private windows).", { error: true });
    return;
  }

  const t0 = performance.now();
  const bytes = await download(info.snapshotParts, "Downloading the machine", info);
  status("Starting the machine…");
  progress(null);
  const vm = await createKernel({
    distro: {
      kind: "http",
      url: new URL(`${info.distro}.erofs`, location.href).href,
      readOnly: true,
      sha256: info.distroSha256, // the snapshot knows the image by it
      ignoreValidator: true, // GitHub Pages' edge nodes disagree on ETags
    },
    memoryMiB: info.memoryMiB,
    cpus: info.cpus,
    restore: decodeSnapshot(bytes),
    net: offline,
    // Several CPUs run in Web Workers, which needs a cross-origin isolated
    // page. Without isolation (one CPU), the kernel runs on this thread.
    worker: crossOriginIsolated,
    transferRestore: true,
    log: () => {},
  });
  machineStarted(vm);

  // The buttons and the About dialog's commands type into the shell, but only
  // at its prompt: the shell drops what arrives just before its prompt, as it
  // takes the terminal back. So watch the output for the prompt ("~ ⇒ ").
  let prompted;
  const prompt = new Promise((resolve) => (prompted = resolve));
  let atPrompt = false;
  let queued = null;
  const plain = (text) => text.replace(/\x1b\][^\x07\x1b]*(\x07|\x1b\\)|\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b./g, "");

  // One shell at a time in the terminal. When it ends (`exit` or Ctrl-D),
  // a new one starts in its place: the machine, Funnel and the files stay
  // as they are. Shells that keep ending at once stop the loop.
  let pty = null;
  let quickExits = 0;
  async function startShell() {
    const started = performance.now();
    const shell = await vm.spawn(undefined, undefined, { cols: term.cols, rows: term.rows });
    pty = shell;
    atPrompt = false;
    const decoder = new TextDecoder();
    shell.output.pipeTo(new WritableStream({
      write: (chunk) => {
        term.write(chunk);
        const text = plain(decoder.decode(chunk, { stream: true }));
        if (text) atPrompt = /⇒ $/.test(text);
        if (atPrompt) {
          prompted();
          if (queued) {
            const line = queued;
            queued = null;
            setTimeout(() => type(line), 50);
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
  term.onData((data) => pty?.write(data));
  term.onResize(({ cols, rows }) => pty?.resize(cols, rows));
  await startShell();

  await Promise.race([prompt, new Promise((resolve) => setTimeout(resolve, 5000))]);

  // The machine is up: the terminal comes to life.
  const seconds = ((performance.now() - t0) / 1000).toFixed(0);
  $("loading").hidden = true;
  $("terminal").classList.remove("waiting");
  term.options.disableStdin = false;
  term.options.cursorBlink = true;
  for (const id of ["run-hello", "run-drs", "show-hello", "list-tasks", "stop"]) $(id).disabled = false;
  if (!pending) toast(`Ready in ${seconds} s. Try “Run hello.nf” or “Run drs.nf”.`);
  $("about-status").textContent = `The machine is ready (${seconds} s).`;
  term.focus();

  function type(line) {
    term.focus();
    if (!atPrompt) {
      queued = line;
      toast(`“${line}” will run when the current command finishes.`, 4);
      return;
    }
    atPrompt = false;
    pty?.write(line + "\r");
  }
  runCommand = type;
  if (pending) type(pending);
  $("run-hello").onclick = () => type("nextflow run hello.nf");
  $("run-drs").onclick = () => type("nextflow run drs.nf");
  $("show-hello").onclick = () => type("cat hello.nf");
  $("list-tasks").onclick = () => type("curl -s 'localhost:8000/v1/tasks?view=MINIMAL' | jq");
  $("stop").onclick = () => {
    pty?.write("\x03"); // Ctrl-C
    term.focus();
  };

  // The TES side: Funnel's dashboard, or a table of what it reports where the
  // dashboard can't be shown.
  const dashboard = await startDashboard(dashboardReady);
  let seen = "";
  let reloaded = 0;
  const poll = async () => {
    try {
      const res = await vm.fetch("http://localhost:8000/v1/tasks?view=BASIC");
      if (res.ok) {
        const tasks = (await res.json()).tasks ?? [];
        showTasks(tasks);
        // the dashboard doesn't refresh itself: reload it when a task changes,
        // at most every 2 seconds
        const now = tasks.map((t) => `${t.id}:${t.state}`).join();
        if (dashboard && now !== seen && Date.now() - reloaded > 2000) {
          seen = now;
          reloaded = Date.now();
          dashboard.contentWindow?.location.reload();
        }
      }
    } catch {
      // Funnel is busy or restarting; try again on the next tick.
    }
    setTimeout(poll, 1000);
  };
  poll();

  // The DRS side: what drs-lite serves, every 2 seconds.
  const pollDrs = async () => {
    try {
      const res = await vm.fetch("http://localhost:5000/ga4gh/drs/v1/objects");
      if (res.ok) showDrsObjects((await res.json()).objects ?? []);
    } catch {
      // drs-lite is busy; try again on the next tick.
    }
    setTimeout(pollDrs, 2000);
  };
  pollDrs();
  window.demo = { vm, term, get pty() { return pty; } };
}

main().catch((err) => {
  console.error(err);
  status(`Something went wrong: ${err.message}`, { error: true });
  progress(null);
});

// The About dialog's footer: what the machine runs, and the commit it was built from
// (both in demo.json, from versions.mjs). Snapshots built before it have neither.
function showVersions(info) {
  const link = (href, text) => {
    const a = document.createElement("a");
    Object.assign(a, { href, textContent: text, target: "_blank", rel: "noopener" });
    return a;
  };
  const runs = [
    info.nextflow && ["Nextflow", info.nextflow, `https://github.com/nextflow-io/nextflow/releases/tag/v${info.nextflow}`],
    info.nfGa4gh && ["nf-ga4gh", info.nfGa4gh, info.commit ? info.commit.url.replace("/commit/", "/tree/") : "https://github.com/nextflow-io/nf-ga4gh"],
    info.funnel && ["Funnel", info.funnel, `https://github.com/ohsu-comp-bio/funnel/releases/tag/v${info.funnel}`],
  ].filter(Boolean);
  const el = $("about-runs");
  runs.forEach(([name, version, href], i) => el.append(i ? " · " : "", `${name} `, link(href, version)));

  const c = info.commit;
  if (c) {
    const date = new Date(c.date).toLocaleDateString(undefined, { year: "numeric", month: "short", day: "numeric" });
    const sha = document.createElement("code");
    sha.textContent = c.sha.slice(0, 7);
    const shaLink = link(c.url, "");
    shaLink.append(sha);
    $("about-updated").append("Last updated on ", link(c.url, date), " (", shaLink, c.dirty ? ", with local changes)" : ")");
  }
  $("about-versions").hidden = !runs.length && !c;
}
