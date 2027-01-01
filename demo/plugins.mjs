// The released versions of nf-ga4gh that the page offers besides the one in the machine
// (web/plugin.js), from Nextflow's plugin registry, each checked against the registry's
// own checksum. They go in the site, so that the page needs no other server.
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

const REGISTRY = "https://registry.nextflow.io/api/v1/plugins/nf-ga4gh";
const OLDEST = "1.6.2"; // those before it could deadlock with the demo's settings
const MOST = 5;

const newerFirst = (a, b) => b.localeCompare(a, "en", { numeric: true });
const get = async (url) => {
  for (let tries = 1; ; tries++) {
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(60_000) });
      if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
      return Buffer.from(await res.arrayBuffer());
    } catch (err) {
      if (tries === 4) throw new Error(`${url}: ${err.cause?.message ?? err.message}`);
      await new Promise((resolve) => setTimeout(resolve, 2000 * tries));
    }
  }
};

// Puts them in `site`, and returns [{ version, file }], the newest first. The one in the
// machine, `installed`, has no file. `kept` is a folder for what was downloaded.
export async function plugins(site, installed, kept) {
  const { plugin } = JSON.parse(await get(REGISTRY));
  const released = plugin.releases.filter(({ version, status }) => status === "PUBLISHED" && /^\d+\.\d+\.\d+$/.test(version)
    && newerFirst(version, OLDEST) <= 0 && version !== installed).sort((a, b) => newerFirst(a.version, b.version)).slice(0, MOST - 1);
  await mkdir(kept, { recursive: true });
  const sum = (bytes) => createHash("sha512").update(bytes).digest("hex");
  const others = await Promise.all(released.map(async ({ version, sha512sum }) => {
    const file = `nf-ga4gh-${version}.zip`, at = join(kept, file);
    if (!existsSync(at) || sum(await readFile(at)) !== sha512sum) {
      const zip = await get(`${REGISTRY}/${version}/download/${file}`);
      if (sum(zip) !== sha512sum) throw new Error(`${file} is not what the registry says it is`);
      await writeFile(at, zip);
    }
    await copyFile(at, join(site, file));
    return { version, file };
  }));
  return [{ version: installed }, ...others].sort((a, b) => newerFirst(a.version, b.version));
}
