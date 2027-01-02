// Assembles the browser demo into out/site: the page, unkernel, xterm.js,
// the machine's disk and the saved machine, in zstd-compressed parts the page
// decompresses as they arrive. Run build.mjs first.
//
//   node site.mjs [--out DIR] [--quick]
//
// --quick compresses the machine less, for a site that is only tested: a minute less.
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { cp, mkdir, readdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { zstdCompress, zstdDecompressSync, constants as zc } from "node:zlib";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs, promisify } from "node:util";
import { build } from "esbuild";
import { withGuide } from "./guide.mjs";
import { plugins } from "./plugins.mjs";
import { commit } from "./versions.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const mods = join(here, "node_modules");
if (import.meta.main) await main();

async function main() {
  const { values: args } = parseArgs({ options: { out: { type: "string", default: join(here, "out") }, quick: { type: "boolean", default: false } } });
  const out = resolve(args.out);
  const site = join(out, "site"), level = args.quick ? 3 : 19;
  if (["demo.json", "demo.snap.zst", "root.erofs"].some((file) => !existsSync(join(out, file)))) {
    console.error(`No snapshot in ${out}. Run node build.mjs first (with the same --out).`);
    process.exit(1);
  }
  await assemble(site);
  const info = JSON.parse(await readFile(join(out, "demo.json"), "utf8"));
  // The names have a hash of what is in the files: a browser that has kept some
  // of them from an older machine can't mix them with this one's.
  const hash = (bytes) => createHash("sha256").update(bytes).digest("hex").slice(0, 10);
  Object.assign(info, await clients());
  info.plugins = await plugins(site, info.nfGa4gh, join(out, "plugins"));
  info.commit = commit() ?? info.commit; // the page's, which can be newer than the machine
  info.disk = await writeDisk(site, out, hash);
  Object.assign(info, await writeSnapshot(site, join(out, "demo.snap.zst"), "demo.snap", hash, level));
  // the machine with one CPU, for browsers that can't run several (web/main.js)
  if (existsSync(join(out, "demo-1cpu.json"))) {
    const { cpus, distroSha256 } = JSON.parse(await readFile(join(out, "demo-1cpu.json"), "utf8"));
    if (distroSha256 !== info.distroSha256) throw new Error("demo-1cpu.json is of another disk: run node build.mjs --fallback again");
    info.fallback = { cpus, ...await writeSnapshot(site, join(out, "demo-1cpu.snap.zst"), "demo-1cpu.snap", hash, level) };
  } else if (info.cpus > 1) console.log("no demo-1cpu.json: the page will need cross-origin isolation (run node build.mjs --fallback first)");
  // unkernel itself, which the page keeps under this name (getKernel in web/main.js)
  info.kernel = `unkernel.${hash(await readFile(join(site, "unkernel/unkernel.wasm")))}.wasm`;
  await rename(join(site, "unkernel/unkernel.wasm"), join(site, info.kernel));
  await writeFile(join(site, "demo.json"), JSON.stringify(info, null, 2) + "\n");
  await bundle(site);
  console.log(`site in ${site}`);
}

// The versions of the other TES clients in the machine, and of the compliance tests, from where they are pinned
async function clients() {
  const pinned = async (file, version) => {
    const found = version.exec(await readFile(join(here, file), "utf8"));
    if (!found) throw new Error(`no version in ${file}: update clients() in site.mjs`);
    return found[1];
  };
  return { runnerRef: await pinned("fetch-assets.sh", /RUNNER_REF:-([0-9a-f]{40})/), sprocket: await pinned("fetch-assets.sh", /sprocket:v([0-9.]+)/), pyTes: await pinned("compliance/requirements.txt", /^py-tes==([0-9.]+)/m) };
}

// A saved machine, in parts. Returns what the page needs to know of them.
async function writeSnapshot(site, from, name, hash, level) {
  const raw = zstdDecompressSync(await readFile(from));
  // In parts, each a zstd frame of its own: the page fetches several at once and
  // decompresses each one in a worker as soon as it arrives, while the rest
  // download. Browsers have no zstd decoder of their own (gzip would be 18%
  // bigger), so the page brings one: fzstd, 24 KB of JavaScript.
  // Each part is whole records of the snapshot (see snapshotFrom in web/main.js),
  // after the header in the first one.
  const RECORD = 4 + 65536;
  const partBytes = 256 * RECORD; // 16 MiB
  const header = 12 + raw.readUInt32LE(8);
  const start = header + JSON.parse(raw.subarray(12, header)).inputBytes;
  const cuts = [0];
  for (let at = start + partBytes; at < raw.length; at += partBytes) cuts.push(at);
  const frames = await Promise.all(cuts.map(async (offset, i) => {
    const slice = raw.subarray(offset, cuts[i + 1]);
    return { bytes: slice.length, zst: await promisify(zstdCompress)(slice, { params: { [zc.ZSTD_c_compressionLevel]: level } }) };
  }));
  // Several parts to a file, one after the other: GitHub Pages limits how many
  // requests a network may make. `at` is where in its file a part starts.
  const snapshotParts = [];
  const perFile = Math.ceil(frames.length / 2);
  for (let i = 0; i < frames.length; i += perFile) {
    const some = frames.slice(i, i + perFile), all = Buffer.concat(some.map(({ zst }) => zst));
    const file = `${name}.${i / perFile}.${hash(all)}.zst`;
    await writeFile(join(site, file), all);
    let at = 0;
    for (const { bytes, zst } of some) {
      snapshotParts.push({ file, at, bytes, size: zst.length });
      at += zst.length;
    }
  }
  const compressedBytes = snapshotParts.reduce((sum, part) => sum + part.size, 0);
  return { snapshotParts, compressedBytes };
}

// The machine's disk, with the pieces that its start and the examples read at the
// front, in the order they are read (reads.json, from `node run.mjs --examples`):
// the page gets them in few requests. The start's own pieces come first, and its
// count goes into the layout, so that a request for them never drags in a piece that
// only an example needs. Returns the disk's name and its layout, which web/disk.js
// reads.
async function writeDisk(site, out, hash) {
  const PIECE = 262144;
  const image = await readFile(join(out, "root.erofs"));
  const reads = join(out, "reads.json");
  const noted = existsSync(reads) ? JSON.parse(await readFile(reads, "utf8")) : [];
  // an older reads.json is a plain array: then the start's share of it is unknown
  const front = Array.isArray(noted) ? noted : noted.order;
  const start = Array.isArray(noted) ? front.length : noted.start;
  if (!front.length) console.log("no reads.json: the page will need more requests (run node run.mjs --examples first)");
  if (!(start >= 0 && start <= front.length)) throw new Error("reads.json has no sensible start: run node run.mjs --examples again");
  const count = Math.ceil(image.length / PIECE);
  if (new Set(front).size !== front.length || front.some((i) => !(i >= 0 && i < count))) throw new Error("reads.json is not of this disk: run node run.mjs --examples again");
  const first = new Set(front);
  const order = [...front, ...Array.from({ length: count }, (_, i) => i).filter((i) => !first.has(i))];
  const laidOut = Buffer.alloc(count * PIECE); // the last piece, which is shorter, may be anywhere
  order.forEach((piece, at) => image.copy(laidOut, at * PIECE, piece * PIECE, (piece + 1) * PIECE));
  const file = `root.${hash(laidOut)}.erofs`;
  await writeFile(join(site, file), laidOut);
  return `${file}#disk=${[image.length, start, ...front].map((n) => n.toString(36)).join(".")}`;
}

// The service worker sends some addresses to the server in the machine. A file of the
// site among them would never load, and the page would wait for it for good.
async function checkPaths(site) {
  const [, source] = /const FUNNEL = \/(.+)\/;/.exec(await readFile(join(site, "sw.js"), "utf8"));
  const taken = (await readdir(site, { recursive: true })).filter((file) => new RegExp(source).test(`/${file}`));
  if (taken.length) throw new Error(`web/sw.js would send these files' addresses to the TES server: ${taken.join(", ")}`);
}

// The page, without the machine
export async function assemble(site) {
  await rm(site, { recursive: true, force: true });
  await mkdir(join(site, "xterm"), { recursive: true });
  await cp(join(here, "web"), site, { recursive: true });
  await cp(join(mods, "unkernel/dist"), join(site, "unkernel"), { recursive: true });
  await patchUnkernel(site);
  await cp(join(mods, "@xterm/xterm/lib/xterm.mjs"), join(site, "xterm/xterm.mjs"));
  await cp(join(mods, "@xterm/xterm/css/xterm.css"), join(site, "xterm/xterm.css"));
  await cp(join(mods, "@xterm/addon-fit/lib/addon-fit.mjs"), join(site, "xterm/addon-fit.mjs"));
  await cp(join(mods, "@xterm/addon-web-links/lib/addon-web-links.mjs"), join(site, "xterm/addon-web-links.mjs"));
  // the worker that unpacks the machine: one file, as it can't import (startUnzstd in web/main.js)
  await writeFile(join(site, "unpack.js"), (await Promise.all([join(mods, "fzstd/esm/index.mjs"), join(here, "web/unzstd.js")].map((file) => readFile(file, "utf8")))).join("\n"));
  await rm(join(site, "unzstd.js"));
  // the examples' code, for the Examples menu: the page puts them in the machine too
  await cp(join(here, "examples"), join(site, "examples"), { recursive: true });
  for (const file of ["hello.nf", "drs.nf"]) await cp(join(here, file), join(site, "examples", file));
  await writeFile(join(site, "index.html"), await withGuide(join(here, "web")));
  await rm(join(site, "guide.md"));
  await writeIcons(site);
  await checkTexts();
  await checkPaths(site);
  // Cross-origin isolation, for the machine's several CPUs, on hosts that read
  // a _headers file (Netlify, Cloudflare Pages); serve.mjs sends the same
  await writeFile(join(site, "_headers"), `/*
  Cross-Origin-Opener-Policy: same-origin
  Cross-Origin-Embedder-Policy: require-corp
  Cross-Origin-Resource-Policy: cross-origin
`);
}

// The page in two files: index.html, with its styles, icons and small files in it, and
// one script. GitHub Pages limits how many requests a network may make. preview.mjs
// doesn't do this, and shows web/ as it is.
export async function bundle(site) {
  const inPage = ["demo.json", "diagram.json", "icons.svg", "unpack.js"]; // and the examples: web/files.js reads them
  const read = (file) => readFile(join(site, file), "utf8");
  const { metafile } = await build({
    absWorkingDir: site, entryPoints: ["main.js"], outdir: ".", metafile: true, logLevel: "warning",
    bundle: true, format: "esm", target: "esnext", entryNames: "[name].[hash]", // sw.js knows it by this name
    logOverride: { "duplicate-case": "silent" }, // in unkernel
  });
  for (const file of Object.keys(metafile.inputs)) await rm(join(site, file));
  const [script] = Object.keys(metafile.outputs);
  // the icons are in the page, so an icon there is #icon-sun rather than icons.svg#sun
  const icons = (code) => code.replaceAll("icons.svg#", "#icon-");
  await writeFile(join(site, script), icons(await read(script)));

  const styles = ["xterm/xterm.css", "style.css"];
  const css = (await Promise.all(styles.map(read))).join("\n");
  await writeFile(join(site, "style.css"), css); // for matrix/, which has the same
  await rm(join(site, styles[0]));
  const examples = (await readdir(join(site, "examples"))).map((file) => `examples/${file}`);
  const files = Object.fromEntries(await Promise.all([...inPage, ...examples].map(async (file) => [file, await read(file)])));
  const sprite = files["icons.svg"].replace("<svg ", '<svg id="icons" width="0" height="0" style="position: absolute" aria-hidden="true" ').replaceAll('<symbol id="', '<symbol id="icon-');
  const favicon = `data:image/svg+xml,${encodeURIComponent(await read("favicon.svg"))}`;

  let html = icons(await read("index.html"));
  const put = (what, instead) => {
    if (html.split(what).length !== 2) throw new Error(`web/index.html has changed: update bundle() in site.mjs (${what})`);
    html = html.replace(what, () => instead);
  };
  put(`  <link rel="stylesheet" href="${styles[0]}">\n`, "");
  put(`<link rel="stylesheet" href="${styles[1]}">`, `<style>\n${css}</style>`);
  put('href="favicon.svg"', `href="${favicon}"`);
  put("<body>", `<body>\n${sprite}`);
  put('<script type="module" src="main.js"></script>', `<script type="application/json" id="files">${JSON.stringify(files).replaceAll("<", "\\u003c")}</script>
  <script type="module" data-kept src="${script}" onerror="scriptFailed(this)"></script>`);
  await writeFile(join(site, "index.html"), html);
  // they are in the page now; demo.json stays, for preview.mjs and to see what is published
  for (const file of [...inPage.slice(1), "examples"]) await rm(join(site, file), { recursive: true });
}

// The Diagram tab draws any run on the diagram of drs.nf: what that says of
// drs.nf's own files and task must have something to put in its place.
async function checkTexts() {
  const { TEXTS, textsOf } = await import("./web/live.js");
  const { wide, narrow } = JSON.parse(await readFile(join(here, "web/diagram.json"), "utf8"));
  const left = [...wide.items, ...narrow.items].flatMap((item) => textsOf(item.svg ?? ""))
    .filter((text) => /input\.txt|output\.txt|MY_TASK|main\.nf|^command |the process$|373/.test(text) && !TEXTS[text]);
  if (left.length) throw new Error(`web/live.js has no text for: ${left.join(" | ")}`);
}

// unkernel restores a snapshot from one buffer as big as the machine's memory,
// next to the memory itself: twice over is more than a phone gives a page.
// These let the page pass the snapshot in pieces (snapshot.memory.records),
// which unkernel's worker copies into place one at a time, freeing each.
// And the worker reads the disk with web/disk.js and web/steady.js: a read that fails, as when
// a phone's page was left for another app, breaks the machine.
// They fit the version package.json pins; one that no longer fits stops the
// build here.
async function patchUnkernel(site) {
  const patch = async (file, find, replace) => {
    const path = join(site, "unkernel", file);
    const code = await readFile(path, "utf8");
    if (code.split(find).length !== 2) throw new Error(`unkernel/${file} has changed: update patchUnkernel in site.mjs`);
    await writeFile(path, code.replace(find, () => replace));
  };
  // the page gives the pieces to the worker, rather than copying them
  await patch("_chunks/core.mjs",
    "if (!(m.buffer instanceof ArrayBuffer)) return [sentSnapshot(s), []];",
    "if (!(m.buffer instanceof ArrayBuffer)) return [sentSnapshot(s), (m.records ?? []).map((r) => r.buffer)];");
  const { steady } = await import("./web/steady.js");
  const { diskReader } = await import("./web/disk.js");
  if (/["\\]/.test(`${steady}${diskReader}`)) throw new Error('web/steady.js, web/disk.js: no " or \\ in steady() and diskReader(), which go into a string');
  // on one line: without their comments
  const [again, disk] = [steady, diskReader].map((f) => String(f).replace(/\/\/ .*$/gm, "").replace(/\s*\n\s*/g, " "));
  await patch("web.mjs", "/*unkernel-worker:web*/", "/*unkernel-worker:web*/{const said=new BroadcastChannel(`nf-ga4gh-disk`);" +
    `self.fetch=(${disk})((${again})({tries:40,waiting:(limited)=>said.postMessage({limited}),seen:(request)=>said.postMessage({request})}));}`);
  // the worker's restoreSnapshotMemory(memory, snapshot memory, end of what the
  // kernel's module put there). The worker is in a string: no " or \ in here.
  const restore = "function ms(e,t,n=e.byteLength){";
  await patch("web.mjs", restore, restore + "if(t.records){" +
    "e.fill(0,0,n);" +
    "for(let r;r=t.records.shift();){" +
    "const v=new DataView(r.buffer,r.byteOffset);" +
    "for(let i=0;i<r.length;i+=65540)e.set(r.subarray(i+4,i+65540),v.getUint32(i,!0)*65536);" +
    "r.buffer.transfer?.(0)}" +
    "return}");
}

// The page's icons, from Tabler (MIT): one sprite the page uses with
// <svg><use href="icons.svg#sun"/></svg>, so each icon takes the text colour.
async function writeIcons(site) {
  const tabler = join(mods, "@tabler/icons");
  const names = ["sun", "moon", "layout-sidebar-right-collapse", "layout-sidebar-right-expand", "info-circle",
    "external-link", "download", "player-play", "player-stop", "list-details", "x", "text-decrease", "text-increase", "database", "terminal-2", "refresh", "arrows-minimize", "sitemap",
    "player-pause", "search", "file-text", "file-plus", "clipboard-list", "help", "circle-check", "upload", "bulb", "apps", "copy", "check", "folder", "share", "brand-python", "settings", "bug", "menu-2", "server", "cpu", "terminal-2", "playlist", "grip-vertical", "brand-github", "list-check", "arrow-right", "arrow-left", "pencil", "alert-triangle", "chevron-right", "file"];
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
}
