// Opens the built page in a browser and clicks everything a visitor can click, on a
// desktop, on a phone and in a frame on another site, watching the page's own errors
// throughout. It is the check for what no other test here sees: a button that throws, a
// control that has gone missing, a window that will not open, a link that leads nowhere.
//
// It also leaves a picture of every view in out/shots. Half of what goes wrong in a
// page is not an error at all — something stands where it should not — and a person
// glancing at six pictures sees that in a moment.
//
//   node clicks.mjs [--port 8099] [--dir out/site] [--shots out/shots] [--plain]
//                   [--walk desk,phone,framed]
//
// It needs a browser: npx playwright install --with-deps chromium. To run it against
// a browser you already have, set CHROMIUM to it, and PLAYWRIGHT to a playwright-core
// of your own if this folder's packages are not installed.
import { spawn } from "node:child_process";
import { mkdir, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const here = dirname(fileURLToPath(import.meta.url));
const { values: args } = parseArgs({
  options: {
    port: { type: "string", default: "8099" },
    dir: { type: "string", default: join(here, "out/site") },
    walk: { type: "string", default: "desk,phone,framed" }, // to run some of them, or each on its own
    plain: { type: "boolean", default: false }, // without the isolation headers, as on GitHub Pages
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
const server = spawn(process.execPath, [join(here, "serve.mjs"), "--port", args.port, "--dir", args.dir, ...(args.plain ? ["--plain"] : [])], { stdio: "inherit" });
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
const walk = async (size, options, tabs, computer = true) => {
  // the copy buttons need the clipboard, which a browser gives a person on a click
  // and a browser run by a machine only when it is asked for
  const page = await (await browser.newContext({ ...options, permissions: ["clipboard-read", "clipboard-write"] })).newPage();
  page.on("pageerror", (e) => errors.push(`${size}: ${e.message.slice(0, 160)}`));
  page.on("console", (m) => m.type() === "error" && errors.push(`${size}: ${m.text().slice(0, 160)}`));
  await page.addInitScript(() => localStorage.setItem("about", "skip"));
  // where the pill that counts the start stands, for as long as it shows without moving in
  await page.addInitScript(() => {
    window.stood = new Set();
    const look = () => {
      const pill = document.querySelector("#toast.loading:not([hidden])");
      if (pill && !pill.getAnimations().some((a) => a.animationName === "rise")) window.stood.add(Math.round(pill.getBoundingClientRect().top));
      requestAnimationFrame(look);
    };
    requestAnimationFrame(look);
  });
  await page.goto(base);
  await page.waitForFunction(() => document.querySelector("#loading")?.hidden, null, { timeout: 180000 });
  await page.waitForTimeout(1500);
  ok(true, `${size}: the machine is up`);
  const stood = await page.evaluate(() => [...window.stood]);
  ok(stood.length === 1, `${size}: the pill goes where it stood, without a jump`, `${stood.join(", ")} px from the top`);

  // Another version of nf-ga4gh. Nextflow's log says that it started the one it was asked
  // for even if it didn't, so a workflow asks which one is loaded.
  const versions = page.locator(".plugin select"), first = await versions.inputValue();
  const oldest = await versions.locator("option").last().getAttribute("value");
  const loaded = () => page.evaluate(async () => {
    const ask = `println "loaded: \${nextflow.plugin.Plugins.manager.getPlugin('nf-ga4gh').descriptor.version}"`;
    const { stdout } = await window.demo.vm.exec("sh", ["-c", "cd && cat > /tmp/loaded.nf && nextflow run /tmp/loaded.nf"], { input: ask, timeout: 120_000 });
    return /loaded: (\S+)/.exec(stdout)?.[1] ?? stdout;
  });
  // what it says meanwhile stands where the pill stood at the start, on one line
  await page.evaluate(() => {
    window.said = new Set();
    const look = () => {
      const pill = document.querySelector("#toast:not([hidden])");
      if (pill && !pill.getAnimations().some((a) => a.animationName === "rise")) {
        const { top, width, height } = pill.getBoundingClientRect();
        window.said?.add(`${Math.round(top)} px from the top, ${Math.round(height)} high, ${Math.round(width)} wide`);
      }
      if (window.said) requestAnimationFrame(look);
    };
    look();
  });
  for (const version of [oldest, first]) {
    await versions.selectOption(version);
    await page.waitForFunction(() => !document.querySelector(".plugin select").disabled, null, { timeout: 120000 }).catch(() => {});
    const said = await page.locator(".plugin span").innerText(), got = await loaded();
    ok(said === `nf-ga4gh ${version}` && got === version, `${size}: the menu changes nf-ga4gh to ${version}`, `the page says ${said}, and Nextflow has ${got}`);
  }
  const places = await page.evaluate(() => { const { said } = window; window.said = null; return [...said]; });
  ok(places.length === 1 && places[0].startsWith(`${stood[0]} px`), `${size}: what it says stands where the pill stood at the start, on one line and in one width`, places.join("; "));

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
    ["#share-open", "share"]]) await press(where, what);
  // dark first, then light: each the same from the terminal to the panel, under a dark head
  const colours = () => page.evaluate(() => {
    const of = (where) => getComputedStyle(document.querySelector(where)).backgroundColor;
    return { terminal: of(".xterm-scrollable-element") , panel: of("#tasks"), menu: of("#menu"), title: getComputedStyle(document.querySelector(".bar h1")).color };
  });
  for (const [theme, page_] of [["dark", "rgb(22, 15, 38)"], ["light", "rgb(255, 255, 255)"]]) {
    if (theme === "light") await press("#theme", "the light theme");
    const { title, ...rest } = await colours();
    ok(Object.values(rest).every((colour) => colour === page_) && title === "rgb(247, 247, 247)", `${size}: the ${theme} theme is one colour all over, under a dark head`, JSON.stringify({ title, ...rest }));
  }
  await press("#theme", "the dark theme");
  await press("#about-open", "the information card");
  ok(await page.locator("#about[open]").count() === 1, `${size}: the card is open`);
  await page.waitForSelector("#diagram-player .chapters button", { timeout: 10000 }).catch(() => {});
  const shows = () => page.evaluate(() => document.querySelector("#diagram-player .chapters").getBoundingClientRect().bottom <= document.querySelector("#about .dialog-body").getBoundingClientRect().bottom);
  ok(await shows(), `${size}: the card shows its whole timeline`);
  await press("#about .dialog-close button", "the card's close button");
  await shut();

  await press("#debug-open", "the debug symbol");
  const link = await page.locator("#report-ask").getAttribute("href").catch(() => "");
  ok(/^https:\/\/github\.com\/.*issues\/new/.test(link ?? ""), `${size}: Report a problem opens an issue`, link?.slice(0, 48));
  ok(await page.evaluate(() => getComputedStyle(document.querySelector("#runs")).opacity) === "1", `${size}: the versions stay while it is open`);
  await press("#stats-copy", "Copy report");
  await press("#stats .dialog-close button", "the window's close button");
  await press(".runner-ring", "the queue's button");
  await press(".runner-ring", "the queue's button again");

  await press("#run-hello", "Run hello.nf");
  await page.waitForFunction(() => /2 of 2/.test(document.querySelector("#terminal").innerText), null, { timeout: 180000 })
    .then(() => ok(true, `${size}: hello.nf runs through`, "2 of 2"), () => ok(false, `${size}: hello.nf runs through`, "it never finished"));

  // The queue has the run's tasks, and one of them opens in the dashboard, with nothing run again
  await press(".runner-ring", "the queue's button, after a run");
  const sent = page.locator(".runner-done .runner-tasks button");
  await sent.filter({ hasText: "complete" }).nth(1).waitFor({ timeout: 10000 }).catch(() => {});
  ok(await sent.count() === 2, `${size}: the queue has the tasks of hello.nf`, (await sent.allInnerTexts()).join("; ").replace(/\n/g, " "));
  ok(await page.locator(".runner-done button.runner-sent").count() === 0, `${size}: only the tasks open, not the command`);
  const id = (await sent.first().getAttribute("title").catch(() => ""))?.split(": ").pop();
  await press(".runner-done .runner-tasks button", "a task in the queue");
  await page.frameLocator("#dashboard").getByText(id).first().waitFor({ timeout: 15000 })
    .then(() => ok(true, `${size}: it opens in the dashboard`, id), () => ok(false, `${size}: it opens in the dashboard`, id));
  ok(await page.evaluate(() => !document.documentElement.hasAttribute("data-busy")), `${size}: and nothing runs again`);
  if (size === "desk") {
    // Another tab of the demo, in front and with no machine yet, must not be the one that is asked
    const other = await page.context().newPage();
    // and it has no service worker that answers the machine, as in Safari
    await other.addInitScript(() => Object.defineProperty(ServiceWorkerContainer.prototype, "controller", { get: () => null }));
    await other.addInitScript(() => (WebAssembly.compileStreaming = WebAssembly.instantiateStreaming = () => new Promise(() => {})));
    await other.goto(page.url().split("?")[0]);
    await other.bringToFront();
    await other.waitForTimeout(1000);
    // and the frame's address may be outside the site's folder while the dashboard starts
    await page.evaluate(() => document.querySelector("#dashboard").contentWindow.history.replaceState(null, "", "/elsewhere"));
    await page.evaluate(() => document.querySelector(".runner-done .runner-tasks button").click());
    await page.waitForTimeout(500);
    await page.frameLocator("#dashboard").getByText(id).first().waitFor({ timeout: 8000 })
      .then(() => ok(true, `${size}: it opens with another tab of the demo in front`), () => ok(false, `${size}: it opens with another tab of the demo in front`));
    ok(await page.locator("#dashboard-wait").isHidden(), `${size}: and no longer says that it is loading`);
    const offered = (file) => other.evaluate((file) => ({
      pill: [...document.querySelectorAll(".pill-pair:not([hidden])")].some((el) => el.textContent.includes(file)),
      off: [...document.querySelectorAll(".example")].find((el) => el.textContent.includes(`~/${file}`))?.querySelector("button").disabled,
    }), file);
    await other.click("#tab-live");
    const [hello, genome] = [await offered("hello.nf"), await offered("genome.nf")];
    ok(hello.pill && !hello.off && !genome.pill && genome.off, `${size}: what a browser can't run has no button, and is greyed out in Examples`, JSON.stringify({ hello, genome }));
    await other.close();
    await page.bringToFront();
  }
  if (size !== "desk") await press("#views button >> nth=0", "back to the terminal");
  await press("#list-tasks", "List tasks");

  await press("#menu-open", "Examples");
  for (const i of [0, 1]) await press(`#menu .menu-tab >> nth=${i}`, `the panel's tab ${i + 1}`);
  await press('#menu .icon-button[aria-label^="Copy"]', "a command's copy button"); // they are on the second tab
  await press("#menu .menu-tab >> nth=0", "back to the panel's first tab");
  await press("#menu .menu-close", "the panel's close button");

  // Their own files: picked in the panel, read in the machine, and not written
  await press("#menu-open", "Examples, for files");
  const offers = (await page.locator("#menu .upload button:visible b").allInnerTexts()).join(", ");
  ok(offers === (computer ? "Upload files, Upload a folder" : "Upload files"), `${size}: a folder is taken only on a computer, and nothing is there to remove yet`, offers);
  const add = async (where, files, what) => {
    try {
      const [chooser] = await Promise.all([page.waitForEvent("filechooser", { timeout: 6000 }), page.locator(where).click({ timeout: 6000 })]);
      await chooser.setFiles(files);
      ok(true, `${size}: ${what}`);
    } catch (err) {
      ok(false, `${size}: ${what}`, err.message.split("\n")[0]);
    }
  };
  // without the spaces, as a narrow terminal breaks a line anywhere
  const says = async (words, what) => page.waitForFunction((words) => document.querySelector("#terminal").innerText.replace(/\s+/g, "").includes(words), words.replace(/\s+/g, ""), { timeout: 30000 })
    .then(() => ok(true, `${size}: ${what}`), () => ok(false, `${size}: ${what}`, `the terminal never said "${words}"`));
  const type = async (line) => {
    await page.locator("#terminal textarea").focus();
    await page.keyboard.type(`${line}\n`, { delay: 20 });
    await page.evaluate(() => document.activeElement?.blur()); // a phone's tabs make room for its keyboard
  };
  const reads = (text) => ({ name: "image.txt", mimeType: "text/plain", buffer: Buffer.from(text) });
  await add('#menu .upload button:has-text("Upload files")', [reads("picked first\n")], "Upload files, in the panel");
  await says("image.txt", "the file is in the machine");
  await page.waitForTimeout(1000); // for the prompt
  await press(tabs.find(([what]) => what === "examples")[1], "the Files tab, for files");
  await add('#examples-view .upload button:has-text("Upload files")', [reads("and this second\n")], "Upload more files, in the Files tab");
  await says("image-2.txt", "a second file of the same name is beside the first");
  await page.waitForTimeout(1000);
  await type("clear; cat ~/files/*.txt; touch ~/files/new");
  await says("and this second", "the machine reads them");
  await says("picked first", "both of them");
  await says("Read-only file system", "and cannot write there");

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

  // Of the DRS servers, only the machine's is open at first, and the page remembers what was opened
  await press(tabs.find(([what]) => what === "drs")[1], "the DRS objects tab, for its servers");
  const openServers = () => page.evaluate(() => [...document.querySelectorAll(".drs-source")].filter((el) => el.open).map((el) => el.dataset.host).join(", "));
  ok(await openServers() === "localhost:5000", `${size}: only drs-lite is open at first`, await openServers());
  await press('.drs-source[data-host="data.midrc.org"] summary', "MIDRC's objects");
  ok(await page.evaluate(() => localStorage.getItem("drsOpen")) === '{"data.midrc.org":true}', `${size}: and what is opened is remembered`);

  // The compliance tests are listed before they run, and say what they send
  await press(tabs.find(([what]) => what === "tes")[1], "the TES tasks tab, for compliance");
  await press("#tasks-as [data-as=compliance]", "Compliance");
  const test = page.locator(".compliance-test", { hasText: "Refuse an unknown backend parameter" });
  await test.locator("summary").click({ timeout: 15000 })
    .then(() => test.locator(".request + pre").waitFor({ timeout: 60000 }))
    .then(async () => ok(/"INVALID"/.test(await test.innerText()) && /expects\s+400 Bad Request/.test(await test.innerText()), `${size}: a compliance test says what it sends`),
      (err) => ok(false, `${size}: a compliance test says what it sends`, err.message.split("\n")[0]));
  await page.screenshot({ path: join(shots, `${size}-${n++}-compliance.png`) });
  // and they can be paused, between two of them, and stopped
  const title = page.locator(".compliance-title"), does = (what) => `.compliance-buttons button:visible:has-text("${what}")`;
  const reaches = (words, what) => title.filter({ hasText: words }).waitFor({ timeout: 40000 })
    .then(() => ok(true, `${size}: ${what}`), async () => ok(false, `${size}: ${what}`, await title.innerText()));
  // the walk over the views' buttons may have started them already
  if (await page.locator(does("Run")).count()) await press(does("Run"), "Run the compliance tests");
  await reaches(/[1-9]\d* of \d+ tests finished/, "the compliance tests run");
  await press(does("Pause"), "Pause");
  await reaches(/^Paused: /, "they pause once a test is over");
  const held = await title.innerText();
  await page.waitForTimeout(3000);
  ok(await title.innerText() === held, `${size}: and no other starts`, held);
  await press(does("Resume"), "Resume");
  await reaches(/^(?!Paused)\d+ of \d+ tests finished/, "they go on");
  await press(does("Stop"), "Stop");
  await reaches("Stopped before the end", "and stop");

  // What runs have made can be downloaded, one by one or all together
  await page.waitForFunction(() => !document.documentElement.hasAttribute("data-busy"), null, { timeout: 15000 }).catch(() => {});
  if (size !== "desk") await press("#views button >> nth=0", "the terminal, to make some results");
  await type("mkdir -p ~/made; echo one > ~/made/one.txt; echo two > ~/made/two.txt");
  await press(tabs.find(([what]) => what === "examples")[1], "the Files tab, for results");
  const made = page.locator("#examples-view .results");
  await made.locator("li").nth(1).waitFor({ timeout: 15000 }).catch(() => {});
  const names = (await made.locator(".result-line code").allInnerTexts()).join(", ");
  ok(names === "~/made/one.txt, ~/made/two.txt", `${size}: the results are what is new, and no example or upload`, names);
  const saves = async (button, what, right) => {
    try {
      const [download] = await Promise.all([page.waitForEvent("download", { timeout: 20000 }), button.click({ timeout: 6000 })]);
      const bytes = await readFile(await download.path());
      ok(right(bytes, download.suggestedFilename()), `${size}: ${what}`, `${download.suggestedFilename()}, ${bytes.length} bytes`);
    } catch (err) {
      ok(false, `${size}: ${what}`, err.message.split("\n")[0]);
    }
  };
  await saves(made.getByTitle("Download one.txt"), "a result downloads", (bytes, name) => name === "one.txt" && String(bytes) === "one\n");
  await saves(made.getByText("Download all"), "all of them download as a zip", (bytes, name) => name.endsWith(".zip") && bytes.subarray(0, 2).equals(Buffer.from("PK")) && bytes.includes("made/one.txt") && bytes.includes("made/two.txt"));
  await press(tabs.find(([what]) => what === "drs")[1], "the DRS objects tab, for a download");
  const locked = page.locator("#drs-view tr", { hasText: "controlled/variants.tsv" });
  ok(/Passport/.test(await locked.innerText()) && !await locked.getByTitle(/^Download/).count(), `${size}: an object that needs a Passport says so, and has no download`, await locked.innerText());
  await saves(page.locator("#drs-view").getByTitle("Download sequences.fa"), "a DRS object downloads", (bytes) => bytes[0] === 62); // a FASTA file starts with >

  // A run that asks for no DRS object counts its own steps, from 1
  await press(tabs.find(([what]) => what === "diagram")[1], "the Diagram tab, for its steps");
  const steps = async () => (await page.locator("#live-view .chapters b").allInnerTexts()).join("");
  await page.waitForFunction(() => document.querySelectorAll("#live-view .chapters b").length > 3, null, { timeout: 15000 }).catch(() => {});
  ok(await steps() === "1234", `${size}: the diagram of hello.nf has steps 1 to 4`, await steps());

  // Each result says which task made it, and there is a way back from that task
  if (size !== "desk") await press("#views button >> nth=0", "the terminal, for a result of a task");
  await type("nextflow run pipeline.nf");
  await press(tabs.find(([what]) => what === "examples")[1], "the Files tab, for who made it");
  const maker = made.locator(".maker:visible");
  await maker.first().waitFor({ timeout: 40000 }).catch(() => {});
  const told = (await maker.allInnerTexts()).join("; ");
  ok(/^Made by\s+REPORT\s+[0-9a-f]{8}$/.test(told), `${size}: a result says which task made it, and files made by hand say nothing`, told);
  await press("#examples-view .fold", "how it was made");
  const chain = (await maker.locator("ul").first().innerText()).replace(/\s+/g, " ");
  ok(/^kept\.fq\.gz TRIM [0-9a-f]{8} reads\.fq READS [0-9a-f]{8}$/.test(chain), `${size}: which goes back to the first task`, chain);
  await press('#examples-view .peek:text-is("kept.fq.gz")', "a file on the way");
  const start = await maker.locator("pre").first().filter({ hasText: "@" }).innerText({ timeout: 10000 }).catch(() => "");
  ok(/^@\S+\n[ACGT]+\n\+/.test(start), `${size}: whose name shows how it starts, even compressed`, start.slice(0, 30).replaceAll("\n", " "));
  ok(await made.locator(".warning").isVisible(), `${size}: and a warning says that a reload deletes them`);
  await press("#examples-view .task-link", "the task that made it");
  ok(await page.locator("#dashboard-box").isVisible(), `${size}: which opens the task`);
  await press("#go-back", "Back");
  ok(await made.isVisible() && !await page.locator("#go-back").isVisible(), `${size}: and Back is where the link was`);

  const links = await page.evaluate(() => [...document.querySelectorAll("a[href]")].map((a) => ({
    name: (a.textContent || a.getAttribute("aria-label") || "").trim().slice(0, 30), href: a.href, target: a.target, rel: a.rel,
  })));
  const away = links.filter((l) => !l.href.startsWith(base));
  ok(links.every((l) => /^https?:/.test(l.href)), `${size}: every link has a real address`, `${links.length} of them`);
  ok(away.every((l) => l.target === "_blank" && /noopener/.test(l.rel)), `${size}: every link that leaves the page opens a tab of its own`,
    away.filter((l) => l.target !== "_blank").map((l) => l.name).join(", ") || `${away.length} checked`);
  await page.close();
};

const walks = args.walk.split(",");
if (walks.includes("desk")) await walk("desk", { viewport: { width: 1360, height: 900 } },
  [["tes", "#tab-tes"], ["drs", "#tab-drs"], ["diagram", "#tab-live"], ["examples", "#tab-examples"]]);
if (walks.includes("phone")) await walk("phone", phone, [["tes", '#views button[data-view="tes"]'], ["drs", '#views button[data-view="drs"]'],
  ["diagram", '#views button[data-view="live"]'], ["examples", '#views button[data-view="examples"]']], false);

// In a frame, on a page of another site (127.0.0.1 is not localhost), as anyone can embed
// it. The frame starts below the fold: the page around it must stay where it was, with its
// focus, and nothing big may be downloaded until the reader asks for it.
const walkFramed = async () => {
  const size = "framed";
  const host = createServer((_, res) => res.writeHead(200, { "content-type": "text/html" }).end(`<!DOCTYPE html><title>Another site</title>
    <input id="theirs" autofocus><div style="height: 2000px"></div>
    <iframe src="${base}/?theme=dark" title="Demo" allow="clipboard-write; fullscreen" style="width: 100%; height: 600px; border: 0"></iframe>
    <div style="height: 2000px"></div>`));
  await new Promise((resolve) => host.listen(0, "127.0.0.1", resolve));
  const page = await (await browser.newContext({ viewport: { width: 740, height: 900 } })).newPage();
  page.on("pageerror", (e) => errors.push(`${size}: ${e.message.slice(0, 160)}`));
  // Chrome says that it kept the dialogs' autofocus from the page around the frame, which is as it should be
  page.on("console", (m) => m.type() === "error" && !/^Blocked autofocusing/.test(m.text()) && errors.push(`${size}: ${m.text().slice(0, 160)}`));
  let loads = 0;
  const big = [];
  page.on("framenavigated", (f) => f.parentFrame() === page.mainFrame() && loads++);
  page.on("request", (r) => /\.(zst|erofs)$/.test(new URL(r.url()).pathname) && big.push(r.url()));
  await page.goto(`http://127.0.0.1:${host.address().port}/`);
  const demo = page.frames().find((f) => f.url().startsWith(base));
  const left = async () => (await page.evaluate(() => scrollY === 0 && document.activeElement.id === "theirs"));
  await demo.waitForFunction(() => document.querySelector("#start-size").textContent, null, { timeout: 30000, polling: 200 });
  await page.waitForTimeout(2000);
  ok(!big.length, `${size}: nothing big is downloaded until it is asked for`, big[0]);
  ok(await left(), `${size}: the page around it keeps its place and its focus`);
  ok(await demo.locator("#about[open]").count() === 0, `${size}: the guide stays shut`);
  await page.locator("iframe").scrollIntoViewIfNeeded();
  await page.screenshot({ path: join(shots, `${size}-1-start.png`) });
  await demo.locator("#start-demo").click();
  await page.evaluate(() => { scrollTo(0, 0); document.getElementById("theirs").focus(); }); // the reader reads on
  // polled by the clock: a frame out of sight has no animation frames, which is the default
  await demo.waitForFunction(() => document.querySelector("#loading").hidden, null, { timeout: 180000, polling: 500 });
  await page.waitForTimeout(1500);
  ok(await left(), `${size}: and keeps them when the machine is up`);
  await page.locator("iframe").scrollIntoViewIfNeeded();
  await demo.locator("#run-hello").click();
  await demo.waitForFunction(() => /2 of 2/.test(document.querySelector("#terminal").innerText), null, { timeout: 180000 })
    .then(() => ok(true, `${size}: hello.nf runs through`, "2 of 2"), () => ok(false, `${size}: hello.nf runs through`, "it never finished"));
  await page.screenshot({ path: join(shots, `${size}-2-terminal.png`) });
  await demo.locator('#views button[data-view="tes"]').click();
  await demo.frameLocator("#dashboard").getByText("COMPLETE").first().waitFor({ timeout: 15000 })
    .then(() => ok(true, `${size}: the dashboard has the tasks`), () => ok(false, `${size}: the dashboard has the tasks`));
  await page.screenshot({ path: join(shots, `${size}-3-tes.png`) });
  const [own] = await Promise.all([page.context().waitForEvent("page"), demo.locator("#own-tab").click()]);
  ok(own.url().startsWith(base), `${size}: it opens in a tab of its own`, own.url());
  ok(loads === 1, `${size}: it loads once`, `${loads}`);
  await page.context().close();
  host.close();
};
if (walks.includes("framed")) await walkFramed();
await browser.close();

ok(!errors.length, "nothing threw in the whole walk", errors.slice(0, 5).join(" | "));
console.log(bad ? `\n${bad} went wrong. The pictures of each view are in ${shots}.` : `\nEvery button and link answered. Pictures of each view: ${shots}`);
leave(bad ? 1 : 0);
