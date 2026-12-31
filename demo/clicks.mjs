// Opens the built page in a browser and clicks everything a visitor can click, on a
// desktop and on a phone, watching the page's own errors throughout. It is the check
// for what no other test here sees: a button that throws, a control that has gone
// missing, a window that will not open, a link that leads nowhere.
//
// It also leaves a picture of every view in out/shots. Half of what goes wrong in a
// page is not an error at all — something stands where it should not — and a person
// glancing at six pictures sees that in a moment.
//
//   node clicks.mjs [--port 8099] [--dir out/site] [--shots out/shots]
//
// It needs a browser: npx playwright install --with-deps chromium. To run it against
// a browser you already have, set CHROMIUM to it, and PLAYWRIGHT to a playwright-core
// of your own if this folder's packages are not installed.
import { spawn } from "node:child_process";
import { mkdir, rm } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const here = dirname(fileURLToPath(import.meta.url));
const { values: args } = parseArgs({
  options: {
    port: { type: "string", default: "8099" },
    dir: { type: "string", default: join(here, "out/site") },
    shots: { type: "string", default: join(here, "out/shots") },
  },
});
const base = `http://localhost:${args.port}`;
const shots = resolve(args.shots);
const { chromium, devices } = await import(process.env.PLAYWRIGHT ?? "playwright");

let bad = 0;
const ok = (good, what, how = "") => {
  if (!good) bad++;
  console.log(`${good ? "ok  " : "FAIL"} ${what}${how ? `: ${how}` : ""}`);
};

// the site, served as the page needs it: cross-origin isolated, range requests
const server = spawn(process.execPath, [join(here, "serve.mjs"), "--port", args.port, "--dir", args.dir], { stdio: "inherit" });
const leave = (code) => { server.kill("SIGTERM"); process.exit(code); };
for (const signal of ["SIGINT", "SIGTERM"]) process.on(signal, () => leave(1));
for (let i = 0; ; i++) {
  try { await fetch(base); break; } catch { if (i > 50) { console.error("the server never answered"); leave(1); } await new Promise((r) => setTimeout(r, 200)); }
}
await rm(shots, { recursive: true, force: true });
await mkdir(shots, { recursive: true });

const browser = await chromium.launch({ executablePath: process.env.CHROMIUM, args: ["--no-sandbox"] });
const { defaultBrowserType, ...phone } = devices["iPhone 13"];
const errors = [];
const walk = async (size, options, tabs) => {
  // the copy buttons need the clipboard, which a browser gives a person on a click
  // and a browser run by a machine only when it is asked for
  const page = await (await browser.newContext({ ...options, permissions: ["clipboard-read", "clipboard-write"] })).newPage();
  page.on("pageerror", (e) => errors.push(`${size}: ${e.message.slice(0, 160)}`));
  page.on("console", (m) => m.type() === "error" && errors.push(`${size}: ${m.text().slice(0, 160)}`));
  await page.addInitScript(() => localStorage.setItem("about", "skip"));
  await page.goto(base);
  await page.waitForFunction(() => document.querySelector("#loading")?.hidden, null, { timeout: 180000 });
  await page.waitForTimeout(1500);
  ok(true, `${size}: the machine is up`);

  const press = async (where, what) => {
    const before = errors.length;
    try {
      await page.locator(where).first().click({ timeout: 6000 });
    } catch {
      ok(false, `${size}: ${what}`, "it could not be clicked");
      return false;
    }
    await page.waitForTimeout(500);
    ok(errors.length === before, `${size}: ${what}`, errors.slice(before).join(" | "));
    return true;
  };
  const shut = async () => {
    await page.keyboard.press("Escape");
    await page.waitForTimeout(200);
    await page.evaluate(() => { for (const d of document.querySelectorAll("dialog[open]")) d.close(); });
    await page.waitForTimeout(200);
  };

  for (const [where, what] of [["#font-smaller", "the smaller type"], ["#font-larger", "the larger type"],
    ["#theme", "the light and the dark"], ["#share-open", "share"], ["#about-open", "the information card"]]) await press(where, what);
  ok(await page.locator("#about[open]").count() === 1, `${size}: the card is open`);
  await press("#about .dialog-close button", "the card's close button");
  await shut();

  await press("#debug-open", "the debug symbol");
  const link = await page.locator("#report-ask").getAttribute("href").catch(() => "");
  ok(/^https:\/\/github\.com\/.*issues\/new/.test(link ?? ""), `${size}: Report a problem opens an issue`, link?.slice(0, 48));
  await press("#stats-copy", "Copy report");
  await press("#stats .dialog-close button", "the window's close button");
  await press(".runner-ring", "the queue's button");
  await press(".runner-ring", "the queue's button again");

  await press("#run-hello", "Run hello.nf");
  await page.waitForFunction(() => /2 of 2/.test(document.querySelector("#terminal").innerText), null, { timeout: 180000 })
    .then(() => ok(true, `${size}: hello.nf runs through`, "2 of 2"), () => ok(false, `${size}: hello.nf runs through`, "it never finished"));
  await press("#list-tasks", "List tasks");

  await press("#menu-open", "Examples");
  for (const i of [0, 1]) await press(`#menu .menu-tab >> nth=${i}`, `the panel's tab ${i + 1}`);
  await press('#menu .icon-button[aria-label^="Copy"]', "a command's copy button"); // they are on the second tab
  await press("#menu .menu-tab >> nth=0", "back to the panel's first tab");
  await press("#menu .menu-close", "the panel's close button");

  let n = 1;
  await page.screenshot({ path: join(shots, `${size}-${n++}-terminal.png`) });
  for (const [what, where] of tabs) {
    if (!await press(where, `the ${what} view`)) continue;
    await page.screenshot({ path: join(shots, `${size}-${n++}-${what}.png`) });
    ok(await page.evaluate(() => getComputedStyle(document.querySelector(".runner")).visibility) === "hidden" || size === "desk",
      `${size}: the queue's button stays on the terminal`, `on the ${what} view`);
    const inside = page.locator(`:is(#tes-view, #drs-view, #live-view, #examples-view):visible button:visible`);
    for (let i = 0; i < Math.min(await inside.count(), 3); i++) await press(`:is(#tes-view, #drs-view, #live-view, #examples-view):visible button:visible >> nth=${i}`, `${what}, button ${i + 1}`);
    await shut();
  }

  const links = await page.evaluate(() => [...document.querySelectorAll("a[href]")].map((a) => ({
    name: (a.textContent || a.getAttribute("aria-label") || "").trim().slice(0, 30), href: a.href, target: a.target, rel: a.rel,
  })));
  const away = links.filter((l) => !l.href.startsWith(base));
  ok(links.every((l) => /^https?:/.test(l.href)), `${size}: every link has a real address`, `${links.length} of them`);
  ok(away.every((l) => l.target === "_blank" && /noopener/.test(l.rel)), `${size}: every link that leaves the page opens a tab of its own`,
    away.filter((l) => l.target !== "_blank").map((l) => l.name).join(", ") || `${away.length} checked`);
  await page.close();
};

await walk("desk", { viewport: { width: 1360, height: 900 } },
  [["tes", "#tab-tes"], ["drs", "#tab-drs"], ["diagram", "#tab-live"], ["examples", "#tab-examples"]]);
await walk("phone", phone, [["tes", '#views button[data-view="tes"]'], ["drs", '#views button[data-view="drs"]'],
  ["diagram", '#views button[data-view="live"]'], ["examples", '#views button[data-view="examples"]']]);
await browser.close();

ok(!errors.length, "nothing threw in the whole walk", errors.slice(0, 5).join(" | "));
console.log(bad ? `\n${bad} went wrong. The pictures of each view are in ${shots}.` : `\nEvery button and link answered. Pictures of each view: ${shots}`);
leave(bad ? 1 : 0);
