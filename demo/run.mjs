// Restores the saved demo machine, as a visitor's browser would, and runs a
// command in it (by default the hello workflow).
//
//   node run.mjs [--out DIR] [--fallback] [--examples | command...]
//   node run.mjs nextflow run hello.nf
//   node run.mjs sh -c 'wget -qO- localhost:8000/v1/tasks'
//   node run.mjs --examples   # every command of the page's Examples menu
//   node run.mjs --cold       # drs.nf without the warm JVM, which all of those use
//
// --fallback takes the machine with one CPU. --examples also notes which pieces of the disk are read, in which order, in
// reads.json, but not with --fallback: site.mjs lays the page's disk out by it. Its
// `start` is how many of them the start reads, before any example: the page fetches
// those and leaves the rest until they are wanted.
import { createKernel, decodeSnapshot, directBackend } from "unkernel";
import { existsSync } from "node:fs";
import { open, readFile, writeFile } from "node:fs/promises";
import { zstdDecompressSync } from "node:zlib";
import { join, resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { EXAMPLES, putExamples } from "./web/examples.js";

const here = dirname(fileURLToPath(import.meta.url));
// [--out DIR] first, then the command and its arguments, passed through as they are
let argv = process.argv.slice(2);
let outArg = join(here, "out");
if (argv[0] === "--out") [outArg, argv] = [argv[1], argv.slice(2)];
const fallback = argv[0] === "--fallback";
if (fallback) argv = argv.slice(1);
const out = resolve(outArg), saved = join(out, fallback ? "demo-1cpu" : "demo");
const cold = argv[0] === "--cold";
const command = cold ? ["sh", "-c", `cd ~ && NXF_WARM=false nextflow run drs.nf && grep '^gc_rich.*100.0%' drs/results/sequences.gc.tsv`] : argv.length ? argv : ["nextflow", "run", "hello.nf"];
if (!existsSync(`${saved}.json`) || !existsSync(`${saved}.snap.zst`)) {
  console.error(`No snapshot in ${out}. Run node build.mjs first (with the same --out).`);
  process.exit(1);
}
const info = JSON.parse(await readFile(`${saved}.json`, "utf8"));

const secs = (t) => ((Date.now() - t) / 1000).toFixed(1) + " s";
let t = Date.now();
const snap = decodeSnapshot(zstdDecompressSync(await readFile(`${saved}.snap.zst`)));
const examples = command[0] === "--examples";
const PIECE = 262144; // as unkernel reads a disk over HTTP, and as in web/disk.js
const reads = new Set();
const image = join(out, "root.erofs");
if (examples) await noteReads("http://disk/root.erofs");
const vm = await createKernel({
  distro: { ...(examples ? { kind: "http", url: "http://disk/root.erofs" } : { kind: "file", path: image }), readOnly: true, sha256: info.distroSha256 },
  memoryMiB: info.memoryMiB,
  cpus: info.cpus,
  restore: snap,
  net: directBackend(), // the machine was saved with a network device, so it needs one
  log: () => {},
});
console.error(`[restored] ${secs(t)}`);

// the guest's default account, as on the page
const options = { env: { NXF_ANSI_LOG: "false" }, timeout: 1_800_000 };

// as the page does
await putExamples(vm.exec.bind(vm), await Promise.all(EXAMPLES.map(async ({ file }) =>
  [file, await readFile(join(here, ["hello.nf", "drs.nf"].includes(file) ? file : `examples/${file}`), "utf8")])));

if (examples) {
  // What the page does before its prompt appears: it writes the examples in (above),
  // opens a shell, and asks the machine for the task list, the TES server's own
  // dashboard with the files that dashboard asks for, and what DRS it serves. All of
  // that reads parts of programs a visitor would otherwise reach only by running
  // something. The pieces read up to here are the start's; the rest are the examples',
  // and web/disk.js leaves those until one of them is run.
  const shell = await vm.spawn(undefined, undefined, { cols: 80, rows: 24 });
  await new Promise((done) => setTimeout(done, 2000));
  try { shell.close(); } catch { /* it has read what it reads */ }
  await vm.exec("sh", ["-c", [
    "wget -qO- http://localhost:8000/v1/tasks > /dev/null",
    "wget -qO- http://localhost:8000/v1/service-info > /dev/null",
    "wget -qO /tmp/dash.html http://localhost:8000/ > /dev/null",
    "for at in $(grep -o '\"/[^\"]*\"' /tmp/dash.html | tr -d '\"'); do wget -qO- \"http://localhost:8000$at\" > /dev/null; done",
    "rm -f /tmp/dash.html",
    "wget -qO- http://localhost:5000/ga4gh/drs/v1/objects > /dev/null",
  ].join("\n")], options);
  const start = reads.size;
  console.log(`${start} pieces read by the start, ${(start * PIECE / 2 ** 20).toFixed(1)} MiB`);

  let failed = 0;
  for (const { file, run, then, online } of EXAMPLES) {
    if (online) {
      console.log(`skipped ${run.command}: it reads from a public site, through the page`);
      continue;
    }
    for (const { command, prints, fails } of [run, then].filter(Boolean)) {
      t = Date.now();
      const r = await vm.exec("sh", ["-c", `cd ~ && [ -f ${file} ] && ${command}`], options);
      const ok = (r.exitCode !== 0) === Boolean(fails) && prints.test(fails ? r.stdout + r.stderr : r.stdout);
      console.log(`${ok ? "ok    " : "FAILED"} ${command} (${secs(t)})`);
      if (ok) continue;
      failed++;
      console.log(`exit ${r.exitCode}, looking for ${prints}\n${r.stdout}\n${r.stderr}`);
    }
  }
  if (!fallback) await writeFile(join(out, "reads.json"), JSON.stringify({ start, order: [...reads] }) + "\n");
  console.log(`${reads.size} pieces of the disk read, ${(reads.size * PIECE / 2 ** 20).toFixed(0)} MiB`);
  process.exit(failed ? 1 : 0);
}

// Answers unkernel's requests for the disk from the file, as the page's server
// would, and notes them.
async function noteReads(url) {
  const file = await open(image);
  const { size } = await file.stat();
  const { fetch } = globalThis;
  globalThis.fetch = async (what, init = {}) => {
    if (String(what) !== url) return fetch(what, init);
    const [first, last] = new Headers(init.headers).get("range").match(/\d+/g).map(Number);
    const end = Math.min(last, size - 1);
    for (let i = Math.floor(first / PIECE); i * PIECE <= end; i++) reads.add(i);
    const { buffer } = await file.read(Buffer.alloc(end - first + 1), 0, end - first + 1, first);
    return new Response(buffer, { status: 206, headers: { "Content-Range": `bytes ${first}-${end}/${size}` } });
  };
}

t = Date.now();
const r = await vm.exec(command[0], command.slice(1), options);
process.stdout.write(r.stdout ?? "");
process.stderr.write(r.stderr ?? "");
console.error(`[ran] ${command.join(" ")}: exit ${r.exitCode} in ${secs(t)}`);
if (cold && !/Initialized TES executor/.test(r.stdout)) {
  console.error("It did not use the TES executor.");
  process.exit(1);
}
process.exit(r.exitCode ?? 1);
