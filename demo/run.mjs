// Restores the saved demo machine, as a visitor's browser would, and runs a
// command in it (by default the hello workflow).
//
//   node run.mjs [--out DIR] [--examples | command...]
//   node run.mjs nextflow run hello.nf
//   node run.mjs sh -c 'wget -qO- localhost:8000/v1/tasks'
//   node run.mjs --examples   # every command of the page's Examples menu
import { createKernel, decodeSnapshot, directBackend } from "unkernel";
import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { zstdDecompressSync } from "node:zlib";
import { join, resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { EXAMPLES } from "./web/examples.js";

const here = dirname(fileURLToPath(import.meta.url));
// [--out DIR] first, then the command and its arguments, passed through as they are
let argv = process.argv.slice(2);
let outArg = join(here, "out");
if (argv[0] === "--out") [outArg, argv] = [argv[1], argv.slice(2)];
const out = resolve(outArg);
const command = argv.length ? argv : ["nextflow", "run", "hello.nf"];
if (!existsSync(join(out, "demo.json")) || !existsSync(join(out, "demo.snap.zst"))) {
  console.error(`No snapshot in ${out}. Run node build.mjs first (with the same --out).`);
  process.exit(1);
}
const info = JSON.parse(await readFile(join(out, "demo.json"), "utf8"));

const secs = (t) => ((Date.now() - t) / 1000).toFixed(1) + " s";
let t = Date.now();
const snap = decodeSnapshot(zstdDecompressSync(await readFile(join(out, "demo.snap.zst"))));
const vm = await createKernel({
  distro: { kind: "file", path: join(out, "root.erofs"), readOnly: true, sha256: info.distroSha256 },
  memoryMiB: info.memoryMiB,
  cpus: info.cpus,
  restore: snap,
  net: directBackend(), // the machine was saved with a network device, so it needs one
  log: () => {},
});
console.error(`[restored] ${secs(t)}`);

// the guest's default account, as on the page
const options = { env: { NXF_ANSI_LOG: "false" }, timeout: 1_800_000 };

if (command[0] === "--examples") {
  let failed = 0;
  for (const { file, run, then } of EXAMPLES) {
    for (const { command, prints } of [run, then].filter(Boolean)) {
      t = Date.now();
      const r = await vm.exec("sh", ["-c", `cd ~ && [ -f ${file} ] && ${command}`], options);
      const ok = r.exitCode === 0 && prints.test(r.stdout);
      console.log(`${ok ? "ok    " : "FAILED"} ${command} (${secs(t)})`);
      if (ok) continue;
      failed++;
      console.log(`exit ${r.exitCode}, looking for ${prints}\n${r.stdout}\n${r.stderr}`);
    }
  }
  process.exit(failed ? 1 : 0);
}

t = Date.now();
const r = await vm.exec(command[0], command.slice(1), options);
process.stdout.write(r.stdout ?? "");
process.stderr.write(r.stderr ?? "");
console.error(`[ran] ${command.join(" ")}: exit ${r.exitCode} in ${secs(t)}`);
process.exit(r.exitCode ?? 1);
