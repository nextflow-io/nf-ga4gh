// "Report a problem": what helps to find what went wrong, carried into the form of a new
// issue on GitHub. Nothing in it says who the visitor is: no address, no clock time or
// language, and not the browser's own description of itself (some apps put the phone's
// model and network in that). The machine's logs are not in it: they can hold anything
// that was typed, so anyone who wants them pastes them in themselves.
import { EXAMPLES } from "./examples.js";
import { embedded } from "./embed.js";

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
    ...(embedded ? [["Embedded", "in another page"]] : []), // not which one
    ["Window", `${innerWidth} × ${innerHeight}, at ${+devicePixelRatio.toFixed(2)}×${matchMedia("(pointer: coarse)").matches ? ", touch" : ""}`],
    ...(navigator.deviceMemory ? [["Memory", `${navigator.deviceMemory} GB${navigator.deviceMemory >= 8 ? " or more" : ""}`]] : []),
    ["Service worker", !("serviceWorker" in navigator) ? "not in this browser" : navigator.serviceWorker.controller ? "yes" : "not running"],
  ];
}

const fenced = (text) => `\`\`\`\`text\n${text.replaceAll("````", "'```").trimEnd()}\n\`\`\`\``;
const folded = (title, text) => `<details><summary>${title}</summary>\n\n${text}\n\n</details>`;

// `stats` is what the debug window has (stats.js), `versions` what is in the demo, and
// `failure` what the page says went wrong. The report goes straight into the form of a
// new issue on GitHub: the links below carry it, and are kept filled in while the window
// is open, so that the button opens GitHub itself rather than a window about a window.
// Nothing in it says who the visitor is: no address, no clock time or language, and not
// the browser's own description of itself (some apps put the phone's model in that).
export function setUpReport(links, { stats, versions, failure }) {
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
    return parts;
  }
  // The form's box is filled in from the link, as far as it fits: GitHub refuses long ones,
  // and one who has to sign in first gets it encoded twice. What is folded is dropped first.
  const LONGEST = 6000;
  function linkTo(parts) {
    const link = (list) => `${NEW_ISSUE}&report=${encodeURIComponent(list.join("\n\n"))}`;
    const short = parts.filter((part) => !part.startsWith("<details>"));
    return [link(parts), link([...short, "(The rest is in the demo's debug window: Copy report has all of it.)"])]
      .find((url) => encodeURIComponent(url).length < LONGEST) ?? NEW_ISSUE;
  }
  let turn = 0;
  // Called when the window opens, and when the page fails: a link is ready to be clicked
  // or held at any moment, and until the report is written it is the plain new-issue form.
  return async () => {
    const mine = ++turn;
    const now = await write();
    if (mine !== turn) return; // asked again since
    const url = linkTo(now);
    for (const link of links) if (link) link.href = url;
  };
}
