// The projects that the page runs, with their versions and where they come from. The
// page puts them together; the work is theirs, so it says so wherever one shows.
// Versions are from demo.json (versions.mjs, and site.mjs for the clients).
import { tes } from "./tes.js";

const github = (repo, tag) => `https://github.com/${repo}${tag ? `/releases/tag/${tag}` : ""}`;

// { name, version, home, code, release }, of those that the machine has
export function projects(info) {
  const all = {
    nextflow: { name: "Nextflow", version: info.nextflow, home: "https://www.nextflow.io", repo: "nextflow-io/nextflow" },
    "nf-ga4gh": { name: "nf-ga4gh", version: info.nfGa4gh, repo: "nextflow-io/nf-ga4gh", release: info.commit?.url.replace("/commit/", "/tree/") },
    tes: tes.name === "Funnel"
      ? { name: "Funnel", version: tes.version ?? info.funnel, home: "https://calypr.org/tools/funnel/", repo: "calypr/funnel" }
      : { name: tes.name, version: tes.version, release: tes.link },
    sprocket: { name: "Sprocket", version: info.sprocket, home: "https://sprocket.bio", repo: "stjude-rust-labs/sprocket" },
    "py-tes": { name: "py-tes", version: info.pyTes, repo: "ohsu-comp-bio/py-tes", tagged: false },
    runner: { name: "OpenAPI test runner", home: github("ga4gh/openapi-test-runner"), repo: "ga4gh/openapi-test-runner" },
    // its builds have a date and a commit after the version
    unkernel: { name: "unkernel", version: info.unkernel?.split("-")[0], repo: "pithings/unkernel", release: `https://www.npmjs.com/package/unkernel/v/${info.unkernel}` },
    xterm: { name: "xterm.js", home: "https://xtermjs.org", repo: "xtermjs/xterm.js" },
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
export function list(some, to = "release") {
  return some.flatMap((project, i) => [i ? " · " : "", link(project[to], named(project))]);
}

// Under what a project shows of itself: whose it is, and where to find it
export function credit(what, project) {
  const links = [link(project.release, named(project))];
  if (project.home !== project.code) links.push(link(project.home, "Website"));
  if (project.code) links.push(link(project.code, "GitHub"));
  return [`${what} `, ...links.flatMap((a, i) => [i ? " · " : "", a])];
}
