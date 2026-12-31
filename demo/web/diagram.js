// The diagram in the About dialog, in which selecting a part expands it and
// condenses the others. architecture.py works out where everything is in each
// view and writes diagram.json; this draws it, and moves from view to view.
// What goes on in it, step by step, is in tour.js: a run of any workflow, unless it is
// given another story, as the Diagram tab does (live.js).
import { text } from "./files.js";
import { known, named, tes } from "./tes.js";
import { ANY_RUN, startTour } from "./tour.js";

const SVG = "http://www.w3.org/2000/svg";
const NARROW = 520; // px: below this, the portrait version, which stays legible on phones
const MS = 450;

const ease = (t) => (t < 0.5 ? 4 * t ** 3 : 1 - (2 - 2 * t) ** 3 / 2);
const clamp = (t) => Math.min(1, Math.max(0, t));

export async function showDiagram(box, player, back, story = ANY_RUN) {
  const data = JSON.parse(await text("diagram.json"));
  await known;
  data.inner = data.inner.replaceAll("Funnel", tes.name);
  for (const { items } of [data.wide, data.narrow]) for (const item of items) if (item.svg) item.svg = named(item.svg);
  // two diagrams on a page need names of their own for their markers
  const { prefix = "" } = story, ref = (id) => `url(#${prefix}${id})`;
  data.inner = data.inner.replaceAll(' id="', ` id="${prefix}`);
  if (story.title) data.inner = data.inner.replace(/(<title.*?>)[^<]*(<.title>\s*<desc.*?>)[^<]*/s, (_, a, b) => a + story.title + b + story.describe);
  const still = matchMedia("(prefers-reduced-motion: reduce)");
  let fig, name, parts, hits, signs, boxes, layer, drawn, tour, view = "overview", frame = 0, moving = false;

  const element = (tag, attrs) => {
    const el = document.createElementNS(SVG, tag);
    for (const [k, v] of Object.entries(attrs)) if (v !== undefined) el.setAttribute(k, v);
    return el;
  };

  // A drawing of its own, which the browser can move without painting it again
  const piece = (inner, className) => {
    const el = element("svg", { class: `piece ${className}`, viewBox: "0 0 10 10" });
    el.innerHTML = inner;
    return el;
  };

  // The diagram is in layers, so that little has to be painted as it moves: what
  // stays, the wires, what moves along them (which comes out from behind the
  // boxes), the boxes, each label by itself, and what can be selected.
  function draw(which) {
    cancelAnimationFrame(frame);
    const focused = document.activeElement?.dataset?.area;
    name = which;
    fig = data[which];
    const sheet = (attrs = {}) => element("svg", { viewBox: `0 0 ${fig.size.join(" ")}`, ...attrs });
    const base = sheet({ role: "group", "aria-labelledby": `${prefix}title ${prefix}desc` });
    base.innerHTML = data.inner + fig.static;
    const wires = sheet({ class: "sheet" }), rects = sheet({ class: "sheet" }), top = sheet({ class: "sheet top" });
    layer = document.createElement("div");
    const labels = document.createElement("div");
    parts = fig.items.map((item) => {
      const { kind } = item;
      const el = kind === "rect" ? element("rect", { class: item.cls, rx: item.rx, filter: item.shadow ? ref("shadow") : undefined })
        : kind === "wire" ? element("path", { class: item.cls, "marker-end": ref("arrow"), "marker-start": item.both ? ref("arrow") : undefined })
        : piece(`<g>${item.svg ?? ""}</g>`, "label");
      const ink = kind === "g" ? el.firstChild : el; // what has the classes, and the size
      if (item.step) ink.dataset.step = item.step;
      if (kind === "rect") el.dataset.box = item.in;
      ({ rect: rects, wire: wires, g: labels })[kind].append(el);
      return { el, ink, item, now: item.v[view], light: 1 };
    });
    boxes = Object.fromEntries(parts.filter((p) => p.item.kind === "rect").map((p) => [p.item.in, p]).reverse());
    hits = fig.areas.map((area) => {
      const el = element("rect", { class: "hit", rx: 12, tabindex: 0, role: "button", "data-area": area.area, "aria-label": `${area.label}: details` });
      top.append(el);
      return { el, item: area };
    });
    // a + on the corner of what can be selected, a - while it is open
    signs = fig.areas.map(({ area }) => {
      const el = piece('<circle r="8.5"/><path d="M-4,0 H4"/><path class="up" d="M0,-4 V4"/>', "sign");
      el.dataset.sign = area;
      labels.append(el);
      return { el, area };
    });
    drawn?.remove();
    drawn = document.createElement("div");
    drawn.className = "drawn";
    drawn.append(base, wires, layer, rects, labels, top);
    box.prepend(drawn);
    settle();
    if (focused) box.querySelector(`[data-area="${focused}"]`)?.focus();
  }

  function place() {
    const scale = box.clientWidth / fig.size[0], dots = devicePixelRatio || 1;
    // at rest, on whole pixels: what moves as a picture would blur between them
    const px = (n) => (moving ? n * scale : Math.round(n * scale * dots) / dots);
    const put = (el, x, y) => { el.style.transform = `translate(${px(x)}px, ${px(y)}px)`; };
    if (!moving) drawn.style.setProperty("--piece", `${10 * scale}px`);
    for (const { el, item, now, light } of parts) {
      const on = now.at(-1);
      el.style.opacity = on * light;
      el.style.visibility = on ? "" : "hidden";
      if (item.kind === "g") put(el, now[0], now[1]);
      else if (item.kind === "wire") el.setAttribute("d", `M${now[0]},${now[1]} L${now[2]},${now[3]}`);
      else size(el, now);
    }
    for (const { el, area } of signs) {
      const [x, y, w] = boxes[area].now;
      put(el, x + w - 17, y);
    }
  }

  function size(el, [x, y, w, h]) {
    for (const [k, v] of [["x", x], ["y", y], ["width", w], ["height", h]]) el.setAttribute(k, v);
  }

  function settle() {
    moving = false;
    drawn.classList.remove("moving");
    place();
    for (const { el, item } of hits) {
      size(el, item.v[view]);
      el.setAttribute("aria-expanded", item.area === view);
    }
    for (const { el, area } of signs) el.classList.toggle("open", area === view);
    back.hidden = view === "overview";
    tour?.redrawn();
  }

  function go(to) {
    if (to === view) return;
    view = to;
    cancelAnimationFrame(frame);
    moving = true;
    drawn.classList.add("moving");
    const moves = parts.map((p) => ({ p, from: p.now, to: p.item.v[view] }));
    let spent = 0, last;
    const step = (time) => {
      // a frame that took long slows the move down, rather than make it jump
      spent += Math.min(time - (last ?? time), 34);
      last = time;
      const t = still.matches ? 1 : clamp(spent / MS);
      const k = ease(t);
      for (const { p, from, to } of moves) {
        p.now = t === 1 ? to : from.map((n, i) => n + (to[i] - n) * k);
        // what goes is gone before the boxes close on it; what comes waits until they have opened
        if (t < 1) {
          const [a, b] = [from.at(-1), to.at(-1)];
          p.now[p.now.length - 1] = b < a ? a + (b - a) * clamp(t / 0.3) : a + (b - a) * clamp((t - 0.55) / 0.45);
        }
      }
      if (t === 1) return settle();
      place();
      frame = requestAnimationFrame(step);
    };
    if (still.matches) step(0);
    else frame = requestAnimationFrame(step);
  }

  const toggle = (area) => go(area === view ? "overview" : area);
  box.addEventListener("click", (e) => {
    const area = e.target.closest("[data-area]")?.dataset.area;
    if (area) toggle(area);
  });
  box.addEventListener("keydown", (e) => {
    const area = e.target.dataset?.area;
    // Enter opens a part, and Space is left alone: a part keeps the focus once it is
    // clicked, and Space is how the card under it is read on, not a second way in
    if (area && e.key === "Enter") {
      e.preventDefault();
      toggle(area);
    }
  });
  // Esc goes back to the whole diagram first, and only then closes the dialog
  (box.closest("dialog") ?? box.parentElement).addEventListener("keydown", (e) => {
    if (e.key !== "Escape" || view === "overview" || !box.offsetParent) return;
    e.preventDefault();
    go("overview");
  });
  back.onclick = () => {
    const from = view;
    go("overview");
    box.querySelector(`[data-area="${from}"]`)?.focus({ preventScroll: true });
  };

  const pick = () => (box.clientWidth && box.clientWidth < NARROW ? "narrow" : "wide");
  draw(pick());
  tour = startTour(box, player, {
    ref,
    get view() { return view; }, get moving() { return moving; }, get parts() { return parts; }, get layer() { return layer; },
    get narrow() { return name === "narrow"; }, get scale() { return box.clientWidth / fig.size[0]; },
  }, story);
  new ResizeObserver(() => {
    if (!box.clientWidth) return;
    if (pick() !== name) draw(pick());
    else {
      if (!moving) place();
      tour.redrawn();
    }
  }).observe(box);
  return tour;
}
