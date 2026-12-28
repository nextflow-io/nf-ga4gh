// Draws the site's icon, and the pictures that links to its pages show, into web/. Run it
// again when their words change. It needs a Chromium, and playwright-core, which nothing
// else here does:
//
//   npm install --no-save playwright-core && node pictures.mjs [--browser PATH]
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { chromium } from "playwright-core";

const { values: args } = parseArgs({ options: { browser: { type: "string" } } });
const web = join(import.meta.dirname, "web");
const NIGHT = "#160f26", GREEN = "#0dc09d", LIGHT = "#f7f7f7", BOLT = "#ffc83d"; // as in style.css

// A terminal's prompt and a bolt, in the 16 pixels that a browser's tab gives them
const ICON = `
................
................
................
..gg......yy....
...gg....yy.....
....gg...yy.....
.....gg.yyyyy...
......gg..yy....
.....gg..yy.....
....gg...y......
...gg...........
..gg...ggggggg..
.......ggggggg..
................
................
................`.trim().split("\n");
const N = 16, FILLS = { g: GREEN, y: BOLT };
const paths = {};
ICON.forEach((row, y) => [...row].forEach((k, x) => { if (FILLS[k]) paths[k] = `${paths[k] ?? ""}M${x} ${y}h1v1h-1z`; }));
const svg = (corner) => `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${N} ${N}"><rect width="${N}" height="${N}" rx="${corner}" fill="${NIGHT}"/><g shape-rendering="crispEdges">${Object.entries(paths).map(([k, d]) => `<path fill="${FILLS[k]}" d="${d}"/>`).join("")}</g></svg>\n`;
await writeFile(join(web, "favicon.svg"), svg(3));

const browser = await chromium.launch(args.browser ? { executablePath: args.browser } : { channel: "chrome" });
const page = await browser.newPage();
const shoot = async (width, height, html, file) => {
  await page.setViewportSize({ width, height });
  await page.setContent(html);
  await page.screenshot({ path: join(web, file) });
};
await shoot(192, 192, `<style>body { margin: 0; } svg { display: block; width: 192px; }</style>${svg(0)}`, "apple-touch-icon.png"); // phones round it themselves

const style = `<style>
  body { margin: 0; box-sizing: border-box; width: 1200px; height: 630px; padding: 70px 80px; display: flex; flex-direction: column; justify-content: space-between; background: ${NIGHT}; color: ${LIGHT}; font: 34px/1.4 Inter, system-ui, sans-serif; }
  h1 { margin: 0 0 16px; font-size: 92px; line-height: 1.1; letter-spacing: -.02em; } h1.long { font-size: 80px; } em { color: ${GREEN}; font-family: Georgia, "Liberation Serif", serif; font-weight: 400; }
  p { margin: 0; max-width: 960px; opacity: .85; }
  .flow { display: flex; align-items: center; }
  .flow b { padding: 22px 30px; border: 3px solid ${GREEN}; border-radius: 16px; font-size: 32px; white-space: nowrap; }
  .flow i { flex: 1; position: relative; height: 3px; background: ${GREEN}; font: 600 24px/1 ui-monospace, "Liberation Mono", monospace; color: ${GREEN}; text-align: center; }
  .flow i span { position: absolute; inset: auto 0 14px; }
  .names { display: flex; flex-wrap: wrap; gap: 18px; } .names b { padding: 14px 26px; border: 3px solid ${GREEN}; border-radius: 99px; font-size: 32px; }
</style>`;
await shoot(1200, 630, `${style}<div><h1>nf-ga4gh <em>demo</em></h1><p>Nextflow pipelines over the GA4GH TES and DRS APIs, running in your browser</p></div>
  <div class="flow"><b>Data objects</b><i><span>DRS</span></i><b>Nextflow</b><i><span>TES</span></i><b>Any TES server</b></div>`, "og.png");
await shoot(1200, 630, `${style}<div><h1 class="long">TES <em>compatibility matrix</em></h1><p>Which GA4GH TES server works with your storage, compute and database</p></div>
  <div class="names">${["Storage", "Compute", "Databases", "Access"].map((n) => `<b>${n}</b>`).join("")}</div>`, "matrix/og.png");
await browser.close();
console.log("web/favicon.svg, web/apple-touch-icon.png, web/og.png and web/matrix/og.png are new");
