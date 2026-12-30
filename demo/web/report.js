// "Report a problem": what helps to find what went wrong, to paste into an issue on GitHub.
// It is shown in full before it is copied, and goes nowhere until then or "Open an issue". It has nothing
// about who the visitor is: no address, no clock time or language, and not the browser's
// own description of itself (some apps put the phone's model and network in that). What is
// in the machine's logs can be anything that was typed, so those are only added when asked.
import { EXAMPLES } from "./examples.js";

const NEW_ISSUE = "https://github.com/nextflow-io/nf-ga4gh/issues/new?template=demo.yml";

// The page's last errors and warnings. main.js imports this file first, to miss none.
const MOST = 20, began = Date.now();
const errors = [];
const words = (value) => (value instanceof Error ? `${value.name}: ${value.message}` : typeof value === "string" ? value : (() => { try { return JSON.stringify(value); } catch { return String(value); } })());
function note(kind, values) {
  const text = values.map(words).join(" ").replace(/\s+/g, " ").slice(0, 300), last = errors.at(-1);
  if (last?.text === text) last.times++;
  else errors.push({ at: Date.now(), kind, text, times: 1 });
  if (errors.length > MOST) errors.shift();
}
if (globalThis.window) {
  addEventListener("error", (e) => note("error", [e.error ?? e.message]));
  addEventListener("unhandledrejection", (e) => note("error", [e.reason]));
  for (const [name, kind] of [["error", "error"], ["warn", "warning"]]) {
    const say = console[name];
    console[name] = (...values) => {
      note(kind, values);
      say.apply(console, values);
    };
  }
}

// "Safari 26.1", "iOS 26.1" and "LinkedIn", from how the browser describes itself
export function browserOf(ua, touches = 0) {
  const version = (pattern) => pattern.exec(ua)?.[1];
  const found = [["Edge", /Edg(?:A|iOS)?\/(\d+)/], ["Opera", /OPR\/(\d+)/], ["Samsung Internet", /SamsungBrowser\/([\d.]+)/], ["Firefox", /(?:Firefox|FxiOS)\/([\d.]+)/],
    ["Chrome", /(?:Chrome|CriOS)\/(\d+)/], ["Safari", /Version\/([\d.]+).*Safari/]].find(([, pattern]) => pattern.test(ua));
  const iOS = version(/(?:iPhone|CPU) OS ([\d_]+)/)?.replaceAll("_", ".");
  const system = iOS ? `${/iPad/.test(ua) ? "iPadOS" : "iOS"} ${iOS}` : /Android/.test(ua) ? `Android ${version(/Android ([\d.]+)/) ?? ""}`.trim()
    : /Windows/.test(ua) ? "Windows" : /Macintosh/.test(ua) ? (touches > 1 ? "iPadOS" : "macOS") : /CrOS/.test(ua) ? "ChromeOS" : /Linux/.test(ua) ? "Linux" : "unknown";
  const app = [["LinkedIn", /LinkedInApp/], ["Facebook", /FBAN|FBAV/], ["Instagram", /Instagram/], ["X", /Twitter/], ["Slack", /Slack/], ["Google", /GSA\//]].find(([, pattern]) => pattern.test(ua))?.[0]
    ?? (/; wv\)/.test(ua) || (iOS && !/Safari\//.test(ua)) ? "another app" : null);
  return { browser: found ? `${found[0]} ${version(found[1])}` : iOS ? "Safari's engine" : "unknown", system, app };
}
async function environment() {
  const { browser, system, app } = browserOf(navigator.userAgent, navigator.maxTouchPoints);
  // newer than what the description says, in the browsers that tell (Chrome's)
  const now = await navigator.userAgentData?.getHighEntropyValues?.(["platformVersion"]).catch(() => null);
  const exact = !now?.platformVersion ? system : now.platform === "Windows" ? `Windows ${parseInt(now.platformVersion) >= 13 ? "11" : "10"}` : `${now.platform} ${now.platformVersion}`;
  return [
    ["Browser", `${browser}, on ${exact}`],
    ["Opened in", app ?? "the browser itself"],
    ["Window", `${innerWidth} × ${innerHeight}, at ${+devicePixelRatio.toFixed(2)}×${matchMedia("(pointer: coarse)").matches ? ", touch" : ""}`],
    ...(navigator.deviceMemory ? [["Memory", `${navigator.deviceMemory} GB${navigator.deviceMemory >= 8 ? " or more" : ""}`]] : []),
    ["Service worker", !("serviceWorker" in navigator) ? "not in this browser" : navigator.serviceWorker.controller ? "yes" : "not running"],
  ];
}

// Passwords and the like, as far as they can be told
const SECRET = /((?:pass(?:word|wd)?|token|secret|api[_-]?key|access[_-]?key|authorization|bearer)["']?\s*[=: ]\s*(?:bearer\s+)?["']?)[^\s"',;]+/gi;
export const clean = (log) => log.replace(SECRET, "$1[removed]").replace(/\/\/[^\s/@:]+:[^\s/@]+@/g, "//[removed]@");
const LOGS = [["Nextflow's log, its end", "tail -n 80 ~/.nextflow.log"], ["Funnel's log, its end", "tail -n 40 /var/log/funnel.log"]];
const fenced = (text) => `\`\`\`\`text\n${text.replaceAll("````", "'```").trimEnd()}\n\`\`\`\``;
const folded = (title, text) => `<details><summary>${title}</summary>\n\n${text}\n\n</details>`;

// `stats` is what the debug window has (stats.js), `versions` what is in the demo, `failure`
// what the page says went wrong, and `machine` a way to run a command in it, once it is up.
export function setUpReport(dialog, { stats, versions, failure, machine }) {
  const [text, logs, copy, corner, open, said] = ["#report-text", "#report-logs", "#report-copy", "#report-corner", "#report-open", "#report-said"].map((s) => dialog.querySelector(s));
  const own = (name) => (EXAMPLES.some((e) => name.startsWith(e.file)) ? name : name.replace(/^.*(?=, )/, "one of their own"));
  async function write() {
    const { facts, requests, from } = await stats();
    const after = (at) => `${((at - from) / 1000).toFixed(1)} s`;
    const wrong = failure(), parts = [
      versions().replace(/\s+/g, " ").trim(),
      [...await environment(), ...facts.map(([what, value]) => [what, what === "Last workflow" ? own(value) : value])].map(([what, value]) => `- ${what}: ${value}`).join("\n"),
      ...(wrong ? [`The page says: ${wrong}`] : []),
      errors.length ? `The page's last errors and warnings:\n\n${fenced(errors.map((e) => `${after(e.at)} ${e.kind}: ${e.text}${e.times > 1 ? ` (${e.times} times)` : ""}`).join("\n"))}` : "The page has had no errors.",
      folded("Requests in the last hour, from when this visit began", `| At | File | Status | Size | Took |\n| --- | --- | --- | --- | --- |\n${requests.map((r) => `| ${[after(r.at), ...r.cells].join(" | ")} |`).join("\n")}`),
    ];
    if (logs.checked) for (const [title, command] of LOGS) {
      const log = await machine()?.("sh", ["-c", command]).then((r) => r.stdout, (err) => err.message);
      parts.push(folded(title, fenced(clean(log || "empty").slice(-20_000))));
    }
    return parts;
  }
  // The form's box is filled in from the link, as far as it fits: GitHub refuses long ones,
  // and one who has to sign in first gets it encoded twice. What is folded is left to copy.
  const LONGEST = 6000;
  function linkTo(parts) {
    const link = (list) => `${NEW_ISSUE}&report=${encodeURIComponent(list.join("\n\n"))}`;
    const short = parts.filter((part) => !part.startsWith("<details>"));
    return [link(parts), link([...short, "(The rest didn't fit in the link: Copy has all of it.)"])].find((url) => encodeURIComponent(url).length < LONGEST) ?? NEW_ISSUE;
  }
  let turn = 0;
  const show = async () => {
    const mine = ++turn;
    copy.disabled = corner.disabled = true;
    open.href = NEW_ISSUE;
    const now = await write();
    if (mine !== turn) return; // asked again since
    text.textContent = now.join("\n\n");
    open.href = linkTo(now);
    copy.disabled = corner.disabled = false;
  };
  const take = () => navigator.clipboard.writeText(text.textContent).then(() => {
    said.textContent = "Copied.";
    const use = corner.querySelector("use");
    use.setAttribute("href", "icons.svg#check");
    setTimeout(() => use.setAttribute("href", "icons.svg#copy"), 1500);
  }, () => {
    getSelection().selectAllChildren(text);
    said.textContent = "This browser doesn't let the page copy. The text is selected: copy it yourself.";
  });
  copy.hidden = corner.hidden = !navigator.clipboard;
  copy.onclick = corner.onclick = take;
  logs.onchange = show;
  dialog.addEventListener("click", (e) => e.target === dialog && dialog.close());
  return () => {
    logs.checked = false; // each time, on purpose
    logs.disabled = !machine();
    said.textContent = "";
    text.textContent = "Gathering…";
    dialog.showModal();
    text.scrollTop = 0;
    show();
  };
}
