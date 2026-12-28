// What the demo machine runs, and the commit of this checkout, for the page's
// About dialog. Read from the assets themselves, so the page can't drift from
// what's installed:
//
//   Nextflow   META-INF/build-info.properties in nextflow.jar
//   Funnel     the Go build info in the funnel binary (as `go version -m` shows it)
//   nf-ga4gh   assets/nf-ga4gh.version, written by fetch-assets.sh
//
//   node versions.mjs [--assets DIR]   prints them
import { readFile } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { join, resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));

export async function versions(assets) {
  const funnel = await funnelVersion(join(assets, "funnel"));
  return {
    nextflow: nextflowVersion(join(assets, "nextflow.jar")),
    funnel,
    // the TES server, for the page: see web/tes.js
    tes: { name: "Funnel", version: funnel, link: `https://github.com/ohsu-comp-bio/funnel/releases/tag/v${funnel}`, endpoint: "http://localhost:8000", dashboard: true, tasksRunIn: "nocontainer" },
    nfGa4gh: (await readFile(join(assets, "nf-ga4gh.version"), "utf8")).trim(),
    commit: commit(),
  };
}

function nextflowVersion(jar) {
  const r = spawnSync("unzip", ["-p", jar, "META-INF/build-info.properties"], { encoding: "utf8" });
  return /^version=(.+)$/m.exec(r.stdout ?? "")?.[1]?.trim() ?? null;
}

// Go writes the main module's version into the binary as text: "mod <path> <version>".
// The slim build's patch makes it "v0.11.8+dirty"; the page shows the release.
async function funnelVersion(bin) {
  const m = /\nmod\t[^\t\n]+\t([^\t\n]+)/.exec((await readFile(bin)).toString("latin1"));
  return m ? m[1].replace(/^v/, "").replace(/\+dirty$/, "") : null;
}

// The checkout this build runs from. In GitHub Actions, the repository it runs in.
export function commit() {
  const git = (...a) => spawnSync("git", ["-C", here, ...a], { encoding: "utf8" }).stdout?.trim() || null;
  const sha = git("rev-parse", "HEAD");
  if (!sha) return null;
  const { GITHUB_SERVER_URL: server, GITHUB_REPOSITORY: repo } = process.env;
  return {
    sha,
    date: git("log", "-1", "--format=%cI", sha),
    dirty: !!git("status", "--porcelain", "--untracked-files=no"),
    url: `${server && repo ? `${server}/${repo}` : "https://github.com/nextflow-io/nf-ga4gh"}/commit/${sha}`,
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const i = process.argv.indexOf("--assets");
  console.log(JSON.stringify(await versions(resolve(i > 0 ? process.argv[i + 1] : join(here, "assets"))), null, 2));
}
