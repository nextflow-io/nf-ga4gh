// The projects that the page runs, with their versions and where they come from. The
// page puts them together; the work is theirs, so it says so wherever one shows.
// Versions are from demo.json (versions.mjs, and site.mjs for the clients).
import { tes } from "./tes.js";

const github = (repo, tag) => `https://github.com/${repo}${tag ? `/releases/tag/${tag}` : ""}`;

// { name, version, does, home, code, release }, of those that the machine has
export function projects(info) {
  const all = {
    nextflow: { name: "Nextflow", does: "Runs the workflows", version: info.nextflow, home: "https://www.nextflow.io", repo: "nextflow-io/nextflow" },
    "nf-ga4gh": { name: "nf-ga4gh", does: "Connects Nextflow to TES and DRS", version: info.nfGa4gh, repo: "nextflow-io/nf-ga4gh",
      release: info.plugin ? github("nextflow-io/nf-ga4gh", info.plugin) : info.commit?.url.replace("/commit/", "/tree/") }, // a release that was picked (plugin.js), or this page's own
    tes: tes.name === "Funnel"
      ? { name: "Funnel", does: "The TES server and its dashboard", version: tes.version ?? info.funnel, home: "https://calypr.org/tools/funnel/", repo: "calypr/funnel" }
      : { name: tes.name, does: "The TES server", version: tes.version, release: tes.link },
    sprocket: { name: "Sprocket", does: "Runs the WDL example", version: info.sprocket, home: "https://sprocket.bio", repo: "stjude-rust-labs/sprocket" },
    "py-tes": { name: "py-tes", does: "Runs the Python example", version: info.pyTes, repo: "ohsu-comp-bio/py-tes", tagged: false },
    runner: { name: "OpenAPI test runner", does: "Runs the compliance tests", home: github("ga4gh/openapi-test-runner"), repo: "ga4gh/openapi-test-runner" },
    // its builds have a date and a commit after the version
    unkernel: { name: "unkernel", does: "Runs Linux in WebAssembly", version: info.unkernel?.split("-")[0], repo: "pithings/unkernel", release: `https://www.npmjs.com/package/unkernel/v/${info.unkernel}` },
    xterm: { name: "xterm.js", does: "Shows the terminal", home: "https://xtermjs.org", repo: "xtermjs/xterm.js" },
  };
  for (const project of Object.values(all)) {
    const { repo, version, tagged = true } = project;
    project.code = repo && github(repo);
    project.home ??= project.code ?? project.release;
    project.release ??= version && repo && tagged ? github(repo, `v${version}`) : project.home;
  }
  return all;
}

export function link(href, text, title) {
  const a = document.createElement("a");
  Object.assign(a, { href, textContent: text, target: "_blank", rel: "noopener" });
  if (title) a.title = title;
  return a;
}
export const named = ({ name, version }) => (version ? `${name} ${version}` : name);

// "Nextflow 25.10.4 · Funnel 0.12.3", each a link
export function line(some) {
  return some.flatMap((project, i) => [i ? " · " : "", link(project.release, named(project))]);
}

// An entry for each: its name and version, its team (as GitHub has it), and what it does here
export function credits(some) {
  return some.map((project) => {
    const item = document.createElement("li"), team = project.repo?.split("/")[0];
    const text = (tag, words) => Object.assign(document.createElement(tag), { textContent: words });
    const name = text("span", "");
    name.append(link(project.home, project.name));
    if (project.version) name.append(" ", text("small", project.version));
    item.append(name, " ");
    if (team) item.append(link(`https://github.com/${team}`, team, `${team} on GitHub`), " ");
    item.append(text("p", project.does));
    return item;
  });
}
