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

// Download the parts of a gzipped file in order, showing progress, and
// return it uncompressed.
async function download(parts, label, { gzipBytes, snapshotBytes }) {
  let got = 0;
  const joined = new ReadableStream({
    async start(controller) {
      for (const part of parts) {
        const res = await fetch(part);
        if (!res.ok) throw new Error(`${part}: ${res.status} ${res.statusText}`);
        const reader = res.body.getReader();
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          got += value.byteLength;
          progress(got / gzipBytes);
          status(`${label}: ${mib(got)} of ${mib(gzipBytes)} MiB`);
          controller.enqueue(value);
        }
      }
      controller.close();
    },
  });
  const reader = joined.pipeThrough(new DecompressionStream("gzip")).getReader();
  const out = new Uint8Array(snapshotBytes);
  let at = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    out.set(value, at);
    at += value.byteLength;
  }
  return out.subarray(0, at);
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

async function main() {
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

  const term = new Terminal({ fontSize: 13, cursorBlink: true, convertEol: false });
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
