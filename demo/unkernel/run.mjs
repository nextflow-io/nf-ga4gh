// Restores the saved demo machine, as a visitor's browser would, and runs a
// command in it (by default the hello workflow).
//
//   node run.mjs [--out DIR] [command...]
//   node run.mjs nextflow run hello.nf
//   node run.mjs sh -c 'wget -qO- localhost:8000/v1/tasks'
import { createKernel, fetchDistro, decodeSnapshot, directBackend } from "unkernel";
import { readFile } from "node:fs/promises";
import { zstdDecompressSync } from "node:zlib";
import { join, resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
// [--out DIR] first, then the command and its arguments, passed through as they are
let argv = process.argv.slice(2);
let outArg = join(here, "out");
if (argv[0] === "--out") [outArg, argv] = [argv[1], argv.slice(2)];
const out = resolve(outArg);
const command = argv.length ? argv : ["nextflow", "run", "hello.nf"];
const info = JSON.parse(await readFile(join(out, "demo.json"), "utf8"));

const secs = (t) => ((Date.now() - t) / 1000).toFixed(1) + " s";
let t = Date.now();
const snap = decodeSnapshot(zstdDecompressSync(await readFile(join(out, "demo.snap.zst"))));
const vm = await createKernel({
  distro: { kind: "file", path: await fetchDistro(info.distro), readOnly: true, sha256: info.distroSha256 },
  memoryMiB: info.memoryMiB,
  cpus: info.cpus,
  restore: snap,
  net: directBackend(), // the machine was saved with a network device, so it needs one
  log: () => {},
});
console.error(`[restored] ${secs(t)}`);

t = Date.now();
const r = await vm.exec(command[0], command.slice(1), {
  // the guest's default account, as on the page
  env: { NXF_ANSI_LOG: "false" },
  timeout: 1_800_000,
});
process.stdout.write(r.stdout ?? "");
process.stderr.write(r.stderr ?? "");
console.error(`[ran] ${command.join(" ")}: exit ${r.exitCode} in ${secs(t)}`);
process.exit(r.exitCode ?? 1);
