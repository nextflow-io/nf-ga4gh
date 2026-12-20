// Assembles the browser demo into out/site: the page, unkernel, xterm.js,
// the Alpine image and the saved machine, in zstd-compressed parts the page
// decompresses as they arrive. Run build.mjs first.
//
//   node site.mjs [--out DIR]
import { fetchDistro } from "unkernel";
import { existsSync } from "node:fs";
import { cp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { zstdCompressSync, zstdDecompressSync, constants as zc } from "node:zlib";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const here = dirname(fileURLToPath(import.meta.url));
const { values: args } = parseArgs({ options: { out: { type: "string", default: join(here, "out") } } });
const out = resolve(args.out);
const site = join(out, "site");
const mods = join(here, "node_modules");

if (!existsSync(join(out, "demo.json")) || !existsSync(join(out, "demo.snap.zst"))) {
  console.error(`No snapshot in ${out}. Run node build.mjs first (with the same --out).`);
  process.exit(1);
}
await rm(site, { recursive: true, force: true });
await mkdir(join(site, "xterm"), { recursive: true });
await cp(join(here, "web"), site, { recursive: true });
await cp(join(here, "architecture.svg"), join(site, "architecture.svg")); // for the About dialog
await cp(join(mods, "unkernel/dist"), join(site, "unkernel"), { recursive: true });
await cp(join(mods, "@xterm/xterm/lib/xterm.mjs"), join(site, "xterm/xterm.mjs"));
await cp(join(mods, "@xterm/xterm/css/xterm.css"), join(site, "xterm/xterm.css"));
await cp(join(mods, "@xterm/addon-fit/lib/addon-fit.mjs"), join(site, "xterm/addon-fit.mjs"));
await cp(join(mods, "@xterm/addon-web-links/lib/addon-web-links.mjs"), join(site, "xterm/addon-web-links.mjs"));
await cp(join(mods, "fzstd/esm/index.mjs"), join(site, "fzstd.mjs"));
await writeIcons();
// Cross-origin isolation, for the machine's several CPUs, on hosts that read
// a _headers file (Netlify, Cloudflare Pages); serve.mjs sends the same
await writeFile(join(site, "_headers"), `/*
  Cross-Origin-Opener-Policy: same-origin
  Cross-Origin-Embedder-Policy: require-corp
`);

const info = JSON.parse(await readFile(join(out, "demo.json"), "utf8"));
await cp(await fetchDistro(info.distro), join(site, `${info.distro}.erofs`));
const raw = zstdDecompressSync(await readFile(join(out, "demo.snap.zst")));
// In parts, each a zstd frame of its own: the page fetches several at once and
// decompresses each one in a worker as soon as it arrives, while the rest
// download. Browsers have no zstd decoder of their own (gzip would be 18%
// bigger), so the page brings one: fzstd, 24 KB of JavaScript.
const partBytes = 48 * 2 ** 20;
const snapshotParts = [];
let compressedBytes = 0;
for (let at = 0, i = 0; at < raw.length; at += partBytes, i++) {
  const file = `demo.snap.${String(i).padStart(3, "0")}.zst`;
  const slice = raw.subarray(at, at + partBytes);
  const zst = zstdCompressSync(slice, { params: { [zc.ZSTD_c_compressionLevel]: 19 } });
  await writeFile(join(site, file), zst);
  snapshotParts.push({ file, offset: at, bytes: slice.length, size: zst.length });
  compressedBytes += zst.length;
}
await writeFile(join(site, "demo.json"), JSON.stringify({ ...info, snapshotParts, compressedBytes }, null, 2) + "\n");
console.log(`site in ${site}`);

// The page's icons, from Tabler (MIT): one sprite the page uses with
// <svg><use href="icons.svg#sun"/></svg>, so each icon takes the text colour,
// and a favicon.
async function writeIcons() {
  const tabler = join(mods, "@tabler/icons");
  const names = ["sun", "moon", "layout-sidebar-right-collapse", "layout-sidebar-right-expand", "info-circle",
    "external-link", "player-play", "player-stop", "file-code", "list-details", "x", "text-decrease", "text-increase", "database"];
  const inner = async (name) => (await readFile(join(tabler, "icons/outline", `${name}.svg`), "utf8"))
    .replace(/^[\s\S]*?<path stroke="none"[^>]*\/>/, "").replace(/<\/svg>\s*$/, "").trim();
  // on each symbol: an icon drawn through <use> doesn't inherit from the sprite's root
  const strokes = `fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"`;
  const symbols = await Promise.all(names.map(async (name) => `  <symbol id="${name}" viewBox="0 0 24 24" ${strokes}>${await inner(name)}</symbol>`));
  const { version } = JSON.parse(await readFile(join(tabler, "package.json"), "utf8"));
  const license = (await readFile(join(tabler, "LICENSE"), "utf8")).replaceAll("--", "- -").trim();
  await writeFile(join(site, "icons.svg"), `<svg xmlns="http://www.w3.org/2000/svg">
<!-- Tabler Icons ${version}, https://tabler.io/icons

${license}
-->
${symbols.join("\n")}
</svg>
`);
  await writeFile(join(site, "favicon.svg"), `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="#22a06b" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
<!-- Tabler Icons ${version} (MIT): terminal-2 -->
${await inner("terminal-2")}
</svg>
`);
}
