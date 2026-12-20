// Restores the saved demo machine in this tab and connects a terminal to it.
import { checkSupport, createKernel, decodeSnapshot } from "./unkernel/web.mjs";
import { Terminal } from "./xterm/xterm.mjs";
import { FitAddon } from "./xterm/addon-fit.mjs";

const $ = (id) => document.getElementById(id);

function status(text, { error = false } = {}) {
  $("status-text").textContent = text;
  $("status").classList.toggle("error", error);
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
function terminalTheme() {
  const css = getComputedStyle(document.documentElement);
  const v = (name) => css.getPropertyValue(name).trim();
  return { background: v("--term"), foreground: v("--term-fg"), cursor: v("--term-fg") };
}

function setUpThemes() {
  const toggle = $("theme");
  const show = () => {
    const light = document.documentElement.dataset.theme === "light";
    toggle.textContent = light ? "Dark theme" : "Light theme";
    toggle.setAttribute("aria-pressed", String(light));
  };
  show();
  toggle.onclick = () => {
    const theme = document.documentElement.dataset.theme === "light" ? "dark" : "light";
    document.documentElement.dataset.theme = theme;
    localStorage.setItem("theme", theme);
    show();
    if (window.demo) window.demo.term.options.theme = terminalTheme();
  };
}

async function main() {
  setUpThemes();
  const support = await checkSupport().catch(() => null);
  if (support && support.ok === false) {
    status(`This browser can't run the demo: ${support.reasons?.join("; ") ?? "missing features"}. ` +
      "Try a recent Chrome, Edge or Firefox on a desktop.", { error: true });
    return;
  }

  const info = await (await fetch("demo.json")).json();
  if (info.cpus > 1 && !crossOriginIsolated) {
    status("This page needs to be served cross-origin isolated (COOP and COEP headers) " +
      `for the machine's ${info.cpus} CPUs.`, { error: true });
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
  const seconds = ((performance.now() - t0) / 1000).toFixed(0);
  status(`Ready in ${seconds} s. Funnel is already running; try “Run hello.nf”.`);
  $("machine").hidden = false;

  const term = new Terminal({ fontSize: 13, cursorBlink: true, convertEol: false, theme: terminalTheme() });
  const fit = new FitAddon();
  term.loadAddon(fit);
  term.open($("terminal"));
  fit.fit();
  window.addEventListener("resize", () => fit.fit());

  const pty = await vm.spawn(undefined, undefined, { cols: term.cols, rows: term.rows });
  pty.output.pipeTo(new WritableStream({ write: (chunk) => term.write(chunk) }));
  term.onData((data) => pty.write(data));
  term.onResize(({ cols, rows }) => pty.resize(cols, rows));
  term.focus();

  const type = (line) => {
    pty.write(line + "\r");
    term.focus();
  };
  $("run-hello").onclick = () => type("nextflow run hello.nf");
  $("show-hello").onclick = () => type("cat hello.nf");
  $("list-tasks").onclick = () => type("wget -qO- 'localhost:8000/v1/tasks?view=MINIMAL'; echo");

  // The TES side: what Funnel reports for each task Nextflow sent it.
  const poll = async () => {
    try {
      const res = await vm.fetch("http://localhost:8000/v1/tasks?view=BASIC");
      if (res.ok) showTasks((await res.json()).tasks ?? []);
    } catch {
      // Funnel is busy or restarting; try again on the next tick.
    }
    setTimeout(poll, 1000);
  };
  poll();
  window.demo = { vm, pty, term };
}

main().catch((err) => {
  console.error(err);
  status(`Something went wrong: ${err.message}`, { error: true });
  progress(null);
});
