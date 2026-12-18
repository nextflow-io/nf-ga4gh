// Assembles the browser demo into out/site: the page, unkernel, xterm.js,
// the Alpine image and the saved machine (gzipped, which browsers can
// decompress natively, in parts). Run build.mjs first.
//
//   node site.mjs [--out DIR]
import { fetchDistro } from "unkernel";
import { cp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { gzipSync, zstdDecompressSync, constants as zc } from "node:zlib";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const here = dirname(fileURLToPath(import.meta.url));
const { values: args } = parseArgs({ options: { out: { type: "string", default: join(here, "out") } } });
const out = resolve(args.out);
const site = join(out, "site");
const mods = join(here, "node_modules");

await rm(site, { recursive: true, force: true });
await mkdir(join(site, "xterm"), { recursive: true });
await cp(join(here, "web"), site, { recursive: true });
await cp(join(mods, "unkernel/dist"), join(site, "unkernel"), { recursive: true });
await cp(join(mods, "@xterm/xterm/lib/xterm.mjs"), join(site, "xterm/xterm.mjs"));
await cp(join(mods, "@xterm/xterm/css/xterm.css"), join(site, "xterm/xterm.css"));
await cp(join(mods, "@xterm/addon-fit/lib/addon-fit.mjs"), join(site, "xterm/addon-fit.mjs"));

const info = JSON.parse(await readFile(join(out, "demo.json"), "utf8"));
await cp(await fetchDistro(info.distro), join(site, `${info.distro}.erofs`));
const raw = zstdDecompressSync(await readFile(join(out, "demo.snap.zst")));
// In parts of at most 40 MB: GitHub refuses files over 100 MB, so a single
// file could not be put on GitHub Pages. The page joins them back up.
const gz = gzipSync(raw, { level: zc.Z_BEST_COMPRESSION });
const partSize = 40 * 2 ** 20;
const snapshotParts = [];
for (let at = 0, i = 0; at < gz.length; at += partSize, i++) {
  const name = `demo.snap.gz.${String(i).padStart(3, "0")}`;
  await writeFile(join(site, name), gz.subarray(at, at + partSize));
  snapshotParts.push(name);
}
await writeFile(join(site, "demo.json"), JSON.stringify({ ...info, snapshotParts, gzipBytes: gz.length }, null, 2) + "\n");
console.log(`site in ${site}`);
