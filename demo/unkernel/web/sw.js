// The demo's service worker. It does two things.
//
// Cross-origin isolation: the machine's several CPUs need the page to be
// cross-origin isolated, which takes two response headers (COOP and COEP).
// Hosts that can't set headers, such as GitHub Pages, don't send them, so
// this worker adds them to the site's pages, workers and scripts, as
// coi-serviceworker does. The page reloads once, the first time, to get them.
//
// The Funnel dashboard, served from Funnel in the VM. Funnel serves its web
// dashboard at the root of its own server: the page at /tasks, its script
// under /static/, the TES API under /v1/. This worker answers those paths on
// the demo's site by asking the demo page, which runs the VM, to fetch them
// from Funnel (vm.fetch). It works only where the site is at the root of its
// origin.
const FUNNEL = /^\/(tasks|nodes|service-info|v1\/|static\/|login\/token$|favicon\.ico$|manifest\.json$)/;
const ISOLATE = new Set(["document", "iframe", "worker", "sharedworker", "script", "style"]);
const kept = new Map(); // the dashboard's script and styles, fetched once

self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (event) => event.waitUntil(self.clients.claim()));

self.addEventListener("fetch", (event) => {
  const { request } = event;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;
  if (FUNNEL.test(url.pathname)) event.respondWith(forward(request, url));
  else if (request.mode === "navigate" || ISOLATE.has(request.destination)) event.respondWith(isolate(request));
  // everything else (the machine's parts, the Alpine image) goes to the site as usual
});

async function isolate(request) {
  const res = await fetch(request);
  if (res.type === "opaque" || res.status === 0) return res;
  const headers = new Headers(res.headers);
  headers.set("Cross-Origin-Opener-Policy", "same-origin");
  headers.set("Cross-Origin-Embedder-Policy", "require-corp");
  headers.set("Cross-Origin-Resource-Policy", "same-origin");
  return new Response(res.body, { status: res.status, statusText: res.statusText, headers });
}

// The demo page: a window on this site that is not the dashboard itself.
async function demoPage() {
  const windows = await self.clients.matchAll({ type: "window" });
  return windows.find((c) => !FUNNEL.test(new URL(c.url).pathname));
}

async function forward(request, url) {
  const path = url.pathname + url.search;
  if (kept.has(path)) return respond(kept.get(path));
  const page = await demoPage();
  if (!page) return new Response("Open the demo page to see Funnel's dashboard.", { status: 503 });
  const headers = [...request.headers].filter(([name]) => ["accept", "content-type", "authorization"].includes(name));
  const body = ["GET", "HEAD"].includes(request.method) ? null : await request.arrayBuffer();
  const { port1, port2 } = new MessageChannel();
  const reply = new Promise((resolve) => (port1.onmessage = (e) => resolve(e.data)));
  page.postMessage({ type: "funnel-fetch", path, method: request.method, headers, body }, [port2]);
  const res = await reply;
  if (res.error) return new Response(res.error, { status: 502 });
  if (url.pathname.startsWith("/static/") && res.status === 200) kept.set(path, res);
  if (headerOf(res, "content-type").startsWith("text/html")) res.body = forTheFrame(res.body);
  return respond(res);
}

const headerOf = (res, name) => res.headers.find(([n]) => n === name)?.[1] ?? "";

// Two changes to the dashboard's page. It links Roboto and Material Icons from
// Google Fonts: drop them, so that the demo still loads nothing from elsewhere
// (system fonts stand in). And, as Create React App builds do, it unregisters
// every service worker on the site when it starts, this one included: keep it.
// Its one icon from that font (Tags' "add") becomes a plain +.
function forTheFrame(body) {
  const html = new TextDecoder().decode(body)
    .replace(/<link[^>]*fonts\.googleapis\.com[^>]*>/g, "")
    .replace(/<head>/, "<head><script>ServiceWorkerRegistration.prototype.unregister = async () => false;</script>" +
      "<style>.material-icons { font-size: 0 !important } .material-icons::after { content: '+'; font-size: 1.5rem }</style>");
  return new TextEncoder().encode(html);
}

function respond({ status, headers, body }) {
  const h = new Headers(headers.filter(([name]) => !["content-length", "transfer-encoding", "connection"].includes(name)));
  // the page is cross-origin isolated, so a frame in it must say it may be embedded
  h.set("Cross-Origin-Embedder-Policy", "require-corp");
  h.set("Cross-Origin-Resource-Policy", "same-origin");
  return new Response([204, 205, 304].includes(status) ? null : body, { status, headers: h });
}
