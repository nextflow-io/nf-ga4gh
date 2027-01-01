// Shows the page as you edit it, without building the machine: that comes from the
// published site, and the page from web/. Reload to see a change.
//
//   npm ci && node preview.mjs [--port 8080] [--live URL]
//
// Changes to what is in the machine (hello.nf, drs.nf, Nextflow, the plugin) need
// build.mjs, as the machine is the published one.
import { existsSync } from "node:fs";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { withGuide } from "./guide.mjs";
import { plugins } from "./plugins.mjs";
import { serve } from "./serve.mjs";
import { assemble } from "./site.mjs";

const here = import.meta.dirname;
const { values: args } = parseArgs({ options: { port: { type: "string", default: "8080" }, live: { type: "string", default: "https://nextflow-io.github.io/nf-ga4gh/" } } });
const live = args.live.replace(/\/*$/, "/"), INFO = "demo.json";
const site = join(here, "out/preview"), machine = join(here, "out/preview-machine"); // which keeps what was downloaded
await assemble(site);
await mkdir(machine, { recursive: true });

const res = await fetch(live + INFO).catch((err) => { throw new Error(`can't reach ${live}: ${err.cause?.message ?? err.message}`); });
if (!res.ok) throw new Error(`${live}${INFO}: ${res.status} ${res.statusText}`);
const info = await res.json();
for (const part of [...info.snapshotParts, ...info.fallback?.snapshotParts ?? []]) part.at ??= 0; // a machine published when each had a file of its own
delete info.kernel; // unkernel is node_modules'
info.plugins = await plugins(site, info.nfGa4gh, join(here, "out/plugins"));
await writeFile(join(site, INFO), JSON.stringify(info));
const { version } = JSON.parse(await readFile(join(here, "node_modules/unkernel/package.json"), "utf8"));
if (info.unkernel && info.unkernel !== version) console.warn(`The published machine is for unkernel ${info.unkernel}, and this is ${version}: it may not start.`);

// Its files have a hash in their names, so each is downloaded once
const files = new Set([info.disk.split("#")[0], ...[...info.snapshotParts, ...info.fallback?.snapshotParts ?? []].map((part) => part.file)]), coming = new Map();
const download = async (file) => {
  const from = await fetch(live + file);
  if (!from.ok) throw new Error(`${live}${file}: ${from.status}`);
  await writeFile(join(machine, `${file}.part`), from.body);
  await rename(join(machine, `${file}.part`), join(machine, file));
};
serve({
  port: args.port,
  dirs: [join(here, "web"), site, machine],
  async before(path) {
    if (path === "/" || path === "/index.html") return withGuide(join(here, "web"));
    const file = path.slice(1);
    if (!files.has(file) || existsSync(join(machine, file))) return;
    if (!coming.has(file)) coming.set(file, download(file).finally(() => coming.delete(file)));
    await coming.get(file);
  },
});
