// The page in a frame on someone else's page. It is a guest there: it downloads nothing
// big until it is asked to, leaves the reader's focus and place on the page alone, and
// links to itself in a tab of its own, where there is more room and more CPUs.
// (The script in index.html's head knows it first, and holds the start: data-embedded
// and data-start, for style.css.)
export const embedded = globalThis.window ? window.parent !== window : false;

// In a page of another origin, where browsers allow a page less
export const inAnotherSite = () => {
  try {
    return embedded && !window.top.document;
  } catch {
    return true;
  }
};

// The start, which waits for the button, or for a command that needs the machine.
// `?start=auto` doesn't wait, and nor does the page outside a frame.
let go;
const asked = new Promise((resolve) => (go = resolve));
const root = globalThis.document?.documentElement;
export const waits = () => root.dataset.start === "waiting";
export function start() {
  if (root) delete root.dataset.start;
  go();
}
export const started = () => (waits() ? asked : Promise.resolve());

// Whether sw.js answers for this page. Outside a frame a reload sees to that; in one
// there is none, so the first visit waits for the worker to take the page over.
export async function takenOver() {
  if (navigator.serviceWorker.controller) return;
  await new Promise((resolve) => {
    navigator.serviceWorker.addEventListener("controllerchange", resolve, { once: true });
    setTimeout(resolve, 3_000);
  });
}
