// The demo's service worker. It does four things.
//
// Cross-origin isolation: the machine's several CPUs need the page to be
// cross-origin isolated, which takes two response headers (COOP and COEP).
// Hosts that can't set headers, such as GitHub Pages, don't send them, so
// this worker adds them to the site's pages, workers and scripts, as
// coi-serviceworker does. The page reloads once, the first time, to get them.
//
// Fewer requests, as GitHub Pages limits how many a network may make: the page's
// script, whose name has a hash of what is in it, is fetched once. For that
// first reload the page hands over what it has (handOver in main.js). And when the
// site can't be reached, or refuses, the last page that it sent opens instead.
//
// The Funnel dashboard, served from Funnel in the VM. Funnel serves its web
// dashboard at the root of its own server: the page at /tasks, its script
// under /static/, the TES API under /v1/. This worker answers those paths on
// the demo's site by asking the demo page, which runs the VM, to fetch them
// from Funnel (vm.fetch). Where the site is not at the root of its origin
// (/nf-ga4gh/ on GitHub Pages, say), the dashboard opens at /nf-ga4gh/tasks,
// which is in this worker's scope. The worker then gets all of that page's
// requests, those to /static/ and /v1/ included.
//
// Public data: it asks NCI's DRS server and GitHub for the machine (crdc and github, below).
//
// None of the site's own files may be among Funnel's paths: ../site.mjs checks.
const BASE = new URL("./", self.location).pathname; // "/", or "/nf-ga4gh/"
const FUNNEL = /^\/((tasks|nodes)(\/|$)|service-info$|v1\/|static\/|login(\/token)?$|favicon\.ico$|manifest\.json$)/;
const ISOLATE = new Set(["document", "iframe", "worker", "sharedworker", "script", "style"]);
// A path as Funnel knows it: /nf-ga4gh/tasks is its /tasks.
const funnelPath = (pathname) => (pathname.startsWith(BASE) ? pathname.slice(BASE.length - 1) : pathname);
const isFunnel = (url) => FUNNEL.test(funnelPath(url.pathname));
const kept = new Map(); // the dashboard's script and styles, fetched once

self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (event) => event.waitUntil(self.clients.claim()));

self.addEventListener("fetch", (event) => {
  const { request } = event;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;
  // the page asks for this from a worker of its own, to see whether this worker answers
  // for the kernel's workers: Firefox does not give one made from a blob: URL a controller
  if (url.pathname === `${BASE}answers`) event.respondWith(new Response("yes", { headers: { "content-type": "text/plain" } }));
  else if (url.pathname.startsWith(`${BASE}crdc/`)) event.respondWith(crdc(url.pathname.slice(`${BASE}crdc`.length)));
  else if (url.pathname.startsWith(`${BASE}github/`)) event.respondWith(github(url.pathname.slice(`${BASE}github`.length)));
  else if (isFunnel(url)) event.respondWith(forward(event, url));
  else if (request.mode === "navigate" || ISOLATE.has(request.destination)) event.respondWith(isolate(request));
  // everything else (the machine's parts, the Alpine image) goes to the site as usual
});

// The National Cancer Institute's DRS server, for the machine. Web pages may ask it for its
// objects, but not the storage that it says they are in. The Genomic Data Commons, whose
// data it is, has the same files by the same names, and lets pages read them. So say that
// they are there. (Over http: the page's own network, in main.js, asks over https.)
const objects = new Map(); // what it said: Nextflow asks for each several times
async function crdc(path) {
  if (objects.has(path)) return Response.json(objects.get(path));
  try {
    const res = await fetch(`https://nci-crdc.datacommons.io${path}`, { headers: { accept: "application/json" } });
    if (!res.ok) return new Response(await res.text(), { status: res.status });
    const object = await res.json();
    if (object.access_methods) object.access_methods = [{ type: "https", access_url: { url: `http://api.gdc.cancer.gov/data/${object.id}` } }];
    objects.set(path, object);
    return Response.json(object);
  } catch (err) {
    return new Response(`The page could not reach the server: ${err.message}`, { status: 502 });
  }
}

// Files on GitHub, for the machine. GitHub compresses them, and says how long they are then,
// which isn't how long they are here: the machine would get only the start of a file.
async function github(path) {
  try {
    const res = await fetch(`https://raw.githubusercontent.com${path}`);
    const body = await res.arrayBuffer();
    return new Response(body, { status: res.status, headers: { "content-type": res.headers.get("content-type") ?? "application/octet-stream", "content-length": body.byteLength } });
  } catch (err) {
    return new Response(`The page could not reach GitHub: ${err.message}`, { status: 502 });
  }
}

const PAGES = "nf-ga4gh-page";
const LAST = "last", HANDED_OVER = "handed-over";
const isPage = (request) => request.mode === "navigate" && [BASE, `${BASE}index.html`].includes(new URL(request.url).pathname);
const isScript = (request) => /\/main\.[0-9A-Z]{8}\.js$/.test(new URL(request.url).pathname);

async function fromSite(request) {
  const pages = await caches.open(PAGES).catch(() => null); // some browsers keep nothing in a private window
  if (!pages) return { res: await fetch(request) };
  if (isScript(request)) {
    const kept = await pages.match(request.url);
    if (kept) return { res: kept, kept: true };
    const res = await fetch(request.url);
    if (res.ok) await pages.put(request.url, res.clone()).catch(() => {});
    return { res };
  }
  if (!isPage(request)) return { res: await fetch(request) };
  const handed = await pages.match(HANDED_OVER);
  if (handed) {
    await pages.delete(HANDED_OVER);
    await keepPage(pages, handed.clone()).catch(() => {});
    return { res: handed, kept: true };
  }
  const res = await fetch(request).catch((error) => ({ error }));
  if (res.ok) {
    await keepPage(pages, res.clone()).catch(() => {});
    return { res };
  }
  const last = !res.error && res.status !== 429 && res.status < 500 ? null : await pages.match(LAST);
  if (last) return { res: last, kept: true };
  if (res.error) throw res.error;
  return { res };
}

// Keeps a page for when the site can't be reached, and drops the script of the one before.
async function keepPage(pages, res) {
  const html = await res.text();
  const [, script] = /<script [^>]*data-kept[^>]* src="([^"]+)"/.exec(html) ?? [];
  if (!script) return; // not from site.mjs
  await pages.put(LAST, new Response(html, { headers: { "content-type": "text/html; charset=utf-8" } }));
  const { href } = new URL(script, self.location);
  for (const request of await pages.keys()) if (isScript(request) && request.url !== href) await pages.delete(request);
}

async function isolate(request) {
  const { res, kept } = await fromSite(request);
  if (res.type === "opaque" || res.status === 0) return res;
  const headers = new Headers(res.headers);
  headers.set("Cross-Origin-Opener-Policy", "same-origin");
  headers.set("Cross-Origin-Embedder-Policy", "require-corp");
  headers.set("Cross-Origin-Resource-Policy", "cross-origin"); // an isolated page may have this one in a frame
  headers.set("Server-Timing", kept ? "kept" : "asked"); // for web/stats.js
  return new Response(res.body, { status: res.status, statusText: res.statusText, headers });
}

// The demo page whose machine a dashboard shows. Several may be open, each with a machine of
// its own, or with none yet, and a phone puts the tabs behind to sleep. So each page gives
// its frame's address a name (`demo=`, in main.js), and the page of that name answers once
// its machine runs. A dashboard in a tab of its own has no name: any page may answer.
const names = new Map(); // by the dashboard's client, as its address changes
const nameIn = (url) => new URL(url).searchParams.get("demo");
async function demoPage({ request, clientId, resultingClientId }) {
  let name;
  if (request.mode === "navigate") names.set(resultingClientId, (name = nameIn(request.url)));
  else name = names.get(clientId) ?? nameIn((await self.clients.get(clientId))?.url ?? self.location.href);
  const windows = (await self.clients.matchAll({ type: "window" })).filter((c) => !isFunnel(new URL(c.url)));
  return new Promise((resolve) => {
    if (!windows.length) resolve(null);
    for (const page of windows) {
      const { port1, port2 } = new MessageChannel();
      port1.onmessage = () => resolve(page);
      page.postMessage({ type: "funnel-who", name }, [port2]);
    }
  });
}

async function forward(event, url) {
  const { request } = event;
  url.searchParams.delete("demo");
  const path = funnelPath(url.pathname) + url.search;
  if (kept.has(path)) return respond(kept.get(path));
  const page = await demoPage(event);
  if (!page) return new Response("Open the demo page to see Funnel's dashboard.", { status: 503 });
  const headers = [...request.headers].filter(([name]) => ["accept", "content-type", "authorization"].includes(name));
  const body = ["GET", "HEAD"].includes(request.method) ? null : await request.arrayBuffer();
  const { port1, port2 } = new MessageChannel();
  const reply = new Promise((resolve) => (port1.onmessage = (e) => resolve(e.data)));
  page.postMessage({ type: "funnel-fetch", path, method: request.method, headers, body }, [port2]);
  const res = await reply;
  if (res.error) return new Response(res.error, { status: 502 });
  if (path.startsWith("/static/") && res.status === 200) kept.set(path, res);
  if (headerOf(res, "content-type").startsWith("text/html")) res.body = forTheFrame(res.body);
  return respond(res);
}

const headerOf = (res, name) => res.headers.find(([n]) => n === name)?.[1] ?? "";

// Changes to the dashboard's page. It links Roboto and Material Icons from
// Google Fonts: drop them, so that the demo still loads nothing from elsewhere
// (system fonts stand in). And, as Create React App builds do, it unregisters
// every service worker on the site when it starts, this one included: keep it.
// Its one icon from that font (Tags' "add") becomes a plain +. Away from the
// root of the origin, underBase runs before the dashboard's own script.
function forTheFrame(body) {
  const html = new TextDecoder().decode(body)
    .replace(/<link[^>]*fonts\.googleapis\.com[^>]*>/g, "")
    .replace(/<head>/, "<head><script>ServiceWorkerRegistration.prototype.unregister = async () => false;" +
      (BASE === "/" ? "" : `(${underBase})(${JSON.stringify(BASE)});`) + "</script>" +
      "<style>.material-icons { font-size: 0 !important } .material-icons::after { content: '+'; font-size: 1.5rem }</style>");
  return new TextEncoder().encode(html);
}

// Runs in the dashboard's page. Its router expects to be at /tasks, but the
// address has to stay under the site's base (/nf-ga4gh/tasks), or reloading the
// page would leave the demo. So take the base off only while the router reads
// the address: as it starts, on Back and Forward, and when it has set another.
function underBase(base) {
  const replace = history.replaceState.bind(history);
  const push = history.pushState.bind(history);
  const under = (to) => {
    const url = new URL(to ?? location.href, location.href);
    if (url.origin === location.origin && !url.pathname.startsWith(base)) url.pathname = base + url.pathname.slice(1);
    return url.href;
  };
  const takeOff = () => {
    const url = new URL(location.href);
    if (url.pathname.startsWith(base)) url.pathname = url.pathname.slice(base.length - 1);
    replace(history.state, "", url.href);
  };
  const putOn = () => replace(history.state, "", under());
  // the router reads the address back as soon as it has set it
  history.pushState = (state, title, to) => { push(state, title, to); queueMicrotask(putOn); };
  history.replaceState = (state, title, to) => { replace(state, title, to); queueMicrotask(putOn); };
  takeOff();
  // the router has read the address once the dashboard is drawn
  new MutationObserver((_, observer) => {
    if (!document.getElementById("root")?.firstChild) return;
    observer.disconnect();
    putOn();
  }).observe(document, { childList: true, subtree: true });
  // The router's links say /tasks/…. It doesn't read them when clicked, but a
  // link opened in a new tab, or copied, needs the base: add it just before.
  const fixLink = (event) => {
    const link = event.target.closest?.("a[href]");
    if (link) link.href = under(link.href);
  };
  for (const type of ["pointerdown", "keydown", "contextmenu"]) addEventListener(type, fixLink, true);
  // this listener is the first, so it runs before the router's
  addEventListener("popstate", () => {
    takeOff();
    setTimeout(putOn);
  });
}

function respond({ status, headers, body }) {
  const h = new Headers(headers.filter(([name]) => !["content-length", "transfer-encoding", "connection"].includes(name)));
  // the page is cross-origin isolated, so a frame in it must say it may be embedded
  h.set("Cross-Origin-Embedder-Policy", "require-corp");
  h.set("Cross-Origin-Resource-Policy", "same-origin");
  return new Response([204, 205, 304].includes(status) ? null : body, { status, headers: h });
}
