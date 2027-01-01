// Funnel's web dashboard where there is no service worker, as in the browsers that apps
// such as LinkedIn open links in (sw.js serves it everywhere else). This page writes it
// into the frame, and answers what it asks for from the server in the VM. That goes for
// how Funnel's dashboard is built: one script, some styles, and fetch(). Where it isn't,
// this fails, and the page has its own list of the tasks (task-list.js).
export function setUpDirectDashboard(frame, vm, endpoint) {
  const { origin } = new URL(endpoint);
  const text = async (path, accept = "*/*") => {
    const res = await vm.fetch(origin + path, { headers: [["accept", accept]] });
    if (!res.ok) throw new Error(`${path}: ${res.status}`);
    return res.text();
  };
  let parts;
  const load = async () => {
    const page = new DOMParser().parseFromString(await text("/tasks", "text/html"), "text/html");
    const all = (selector, name) => Promise.all([...page.querySelectorAll(selector)].map((el) => text(el.getAttribute(name))));
    const [scripts, styles] = await Promise.all([all("script[src]", "src"), all("link[rel=stylesheet][href^='/']", "href")]);
    if (!scripts.length || !page.getElementById("root")) throw new Error("this isn't a dashboard that the page knows");
    return { scripts, styles };
  };

  // Opens it at a path, or opens it again where it was: it doesn't refresh itself
  return async (path) => {
    const { scripts, styles } = await (parts ??= load());
    const { pathname, search } = frame.contentWindow.location;
    const at = path ? `/${path}` : /^\/(tasks|nodes|service-info)\b/.test(pathname) ? pathname + search : "/tasks";
    // an empty page first, which ends the one before with all that it was doing
    await new Promise((resolve) => {
      frame.addEventListener("load", resolve, { once: true });
      frame.contentWindow.location.replace("about:blank");
    });
    const win = frame.contentWindow, doc = win.document;
    doc.open(); // it has this page's address now, so it may have another of this site
    doc.write('<!DOCTYPE html><html lang="en"><head><meta name="viewport" content="width=device-width, initial-scale=1"><title>Funnel</title></head><body><div id="root"></div></body></html>');
    doc.close();
    win.history.replaceState(null, "", at); // what its router reads. Nothing is asked of the site
    // Back would load an earlier address from the site, which has no such page: so there is none
    win.history.pushState = win.history.replaceState;
    win.fetch = async (what, init) => {
      const request = new win.Request(what, init), url = new URL(request.url);
      const body = ["GET", "HEAD"].includes(request.method) ? null : await request.arrayBuffer();
      const res = await vm.fetch(origin + url.pathname + url.search, { method: request.method, headers: [...request.headers], body });
      return new win.Response([204, 205, 304].includes(res.status) ? null : await res.arrayBuffer(), { status: res.status, headers: [...res.headers] });
    };
    const add = (tag, textContent, more) => doc.head.append(Object.assign(doc.createElement(tag), { textContent, ...more }));
    // as in sw.js: its one icon from Google Fonts is a plain +
    for (const css of [...styles, ".material-icons { font-size: 0 !important } .material-icons::after { content: '+'; font-size: 1.5rem }"]) add("style", css);
    for (const code of scripts) add("script", code, { type: "module" });
  };
}
