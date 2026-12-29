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
export function line(some) {
  return some.flatMap((project, i) => [i ? " · " : "", link(project.release, named(project))]);
}

// A line for each: "Nextflow 25.10.4 · nextflow-io", the team as GitHub has it
export function credits(some) {
  return some.map((project) => {
    const item = document.createElement("li"), team = project.repo?.split("/")[0];
    item.append(link(project.home, named(project)));
    if (team) item.append(" · ", link(`https://github.com/${team}`, team));
    return item;
  });
}

// The names in the middle of the terminal and of the TES server's view give way once
// something is under them: this says whether there is.
export const under = {
  // `el` over the terminal: whether there is text in the cells behind it
  terminal(el, term) {
    const screen = term.element?.querySelector(".xterm-screen")?.getBoundingClientRect(), box = el.getBoundingClientRect();
    if (!screen?.height || !box.height) return false;
    const cell = { w: screen.width / term.cols, h: screen.height / term.rows }, { active } = term.buffer;
    for (let y = Math.max(0, Math.floor((box.top - screen.top) / cell.h)); y < Math.min(term.rows, (box.bottom - screen.top) / cell.h); y++) {
      const row = active.getLine(active.viewportY + y);
      if (row?.translateToString(false, Math.max(0, Math.floor((box.left - screen.left) / cell.w) - 1), Math.ceil((box.right - screen.left) / cell.w) + 1).trim()) return true;
    }
    return false;
  },
  // and over a part of the page, or a frame of this site, by looking at points in it
  page(el, frame) {
    const box = el.getBoundingClientRect(), inside = frame?.contentDocument;
    if (!box.height || (frame && !inside?.body)) return false;
    const at = frame?.getBoundingClientRect(), scale = frame ? at.width / frame.contentWindow.innerWidth : 1;
    // in the middle of what is beside the frame's menu
    const main = inside?.querySelector("main")?.getBoundingClientRect();
    el.style.left = main?.width ? `${(main.left + main.width / 2) * scale}px` : "";
    // text, or the space around it in a row, a paragraph or a button
    const text = (node) => node && ((node.closest("tr, li, p, a, button, summary, pre, h1, h2, h3")?.textContent.trim()) || [...node.childNodes].some((child) => child.nodeType === Node.TEXT_NODE && child.data.trim()));
    for (let i = 0; i <= 24; i++) for (let j = 0; j <= 4; j++) {
      const x = box.left + (box.width * i) / 24, y = box.top + (box.height * j) / 4;
      const found = frame ? inside.elementFromPoint((x - at.left) / scale, (y - at.top) / scale) : document.elementsFromPoint(x, y).find((e) => !el.contains(e));
      if (text(found)) return true;
    }
    return false;
  },
};
