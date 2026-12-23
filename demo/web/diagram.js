// The diagram in the About dialog, in which selecting a part expands it and
// condenses the others. architecture.py works out where everything is in each
// view and writes diagram.json; this draws it, and moves from view to view.
// What goes on in it, step by step, is in tour.js.
import { startTour } from "./tour.js";

const SVG = "http://www.w3.org/2000/svg";
const NARROW = 520; // px: below this, the portrait version, which stays legible on phones
const MS = 450;

const ease = (t) => (t < 0.5 ? 4 * t ** 3 : 1 - (2 - 2 * t) ** 3 / 2);
const clamp = (t) => Math.min(1, Math.max(0, t));

export async function showDiagram(box, player, back) {
  const res = await fetch("diagram.json");
  if (!res.ok) throw new Error(res.statusText);
  const data = await res.json();
  const still = matchMedia("(prefers-reduced-motion: reduce)");
  let fig, name, parts, hits, signs, boxes, layer, tour, view = "overview", frame = 0, moving = false;

  const element = (tag, attrs) => {
    const el = document.createElementNS(SVG, tag);
    for (const [k, v] of Object.entries(attrs)) if (v !== undefined) el.setAttribute(k, v);
    return el;
  };

  function draw(which) {
    cancelAnimationFrame(frame);
    const focused = document.activeElement?.dataset?.area;
    name = which;
    fig = data[which];
    const svg = element("svg", { viewBox: `0 0 ${fig.size.join(" ")}`, role: "group", "aria-labelledby": "title desc" });
    svg.innerHTML = data.inner + fig.static;
    parts = fig.items.map((item) => {
      const el = item.kind === "rect" ? element("rect", { class: item.cls, rx: item.rx, filter: item.shadow ? "url(#shadow)" : undefined })
        : item.kind === "wire" ? element("path", { class: item.cls, "marker-end": "url(#arrow)", "marker-start": item.both ? "url(#arrow)" : undefined })
        : element("g", {});
      if (item.step) el.dataset.step = item.step;
      if (item.kind === "rect") el.dataset.box = item.in;
      if (item.svg) el.innerHTML = item.svg;
      svg.append(el);
      return { el, item, now: item.v[view], light: 1 };
    });
    boxes = Object.fromEntries(parts.filter((p) => p.item.kind === "rect").map((p) => [p.item.in, p]).reverse());
    layer = element("g", {}); // for what moves along the wires: over them, and out from behind the boxes
    parts.find((p) => p.item.kind === "rect").el.before(layer);
    hits = fig.areas.map((area) => {
      const el = element("rect", { class: "hit", rx: 12, tabindex: 0, role: "button", "data-area": area.area, "aria-label": `${area.label}: details` });
      svg.append(el);
      return { el, item: area, now: area.v[view] };
    });
    // a + on the corner of what can be selected, a - while it is open
    signs = fig.areas.map(({ area }) => {
      const el = element("g", { class: "sign", "data-sign": area });
      el.innerHTML = '<circle r="8.5"/><path d="M-4,0 H4"/><path class="up" d="M0,-4 V4"/>';
      svg.append(el);
      return { el, area };
    });
    box.querySelector("svg")?.remove();
    box.prepend(svg);
    place();
    settle();
    if (focused) box.querySelector(`[data-area="${focused}"]`)?.focus();
  }

  function place() {
    for (const { el, item, now, light } of parts) {
      const on = now.at(-1);
      el.style.opacity = on * light;
      el.style.visibility = on ? "" : "hidden";
      if (item.kind === "g") el.setAttribute("transform", `translate(${now[0]} ${now[1]})`);
      else if (item.kind === "wire") el.setAttribute("d", `M${now[0]},${now[1]} L${now[2]},${now[3]}`);
      else size(el, now);
    }
    for (const { el, now } of hits) size(el, now);
    for (const { el, area } of signs) {
      const [x, y, w] = boxes[area].now;
      el.setAttribute("transform", `translate(${x + w - 17} ${y})`);
    }
  }

  function size(el, [x, y, w, h]) {
    for (const [k, v] of [["x", x], ["y", y], ["width", w], ["height", h]]) el.setAttribute(k, v);
  }

  function settle() {
    moving = false;
    for (const { el, item } of hits) el.setAttribute("aria-expanded", item.area === view);
    for (const { el, area } of signs) el.classList.toggle("open", area === view);
    back.hidden = view === "overview";
    tour?.redrawn();
  }

  function go(to) {
    if (to === view) return;
    view = to;
    cancelAnimationFrame(frame);
    moving = true;
    const moves = [...parts, ...hits].map((p) => ({ p, from: p.now, to: p.item.v[view], fades: parts.includes(p) }));
    const start = performance.now();
    const step = (time) => {
      const t = still.matches ? 1 : clamp((time - start) / MS);
      const k = ease(t);
      for (const { p, from, to, fades } of moves) {
        p.now = t === 1 ? to : from.map((n, i) => n + (to[i] - n) * k);
        // what goes is gone before the boxes close on it; what comes waits until they have opened
        if (fades && t < 1) {
          const [a, b] = [from.at(-1), to.at(-1)];
          p.now[p.now.length - 1] = b < a ? a + (b - a) * clamp(t / 0.3) : a + (b - a) * clamp((t - 0.55) / 0.45);
        }
      }
      place();
      if (t < 1) frame = requestAnimationFrame(step);
      else settle();
    };
    step(start);
  }

  const toggle = (area) => go(area === view ? "overview" : area);
  box.addEventListener("click", (e) => {
    const area = e.target.closest("[data-area]")?.dataset.area;
    if (area) toggle(area);
  });
  box.addEventListener("keydown", (e) => {
    const area = e.target.dataset?.area;
    if (area && (e.key === "Enter" || e.key === " ")) {
      e.preventDefault(); // Space would scroll
      toggle(area);
    }
  });
  // Esc goes back to the whole diagram first, and only then closes the dialog
  box.closest("dialog").addEventListener("keydown", (e) => {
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
    get view() { return view; }, get moving() { return moving; }, get parts() { return parts; }, get layer() { return layer; },
    get scale() { return box.clientWidth / fig.size[0]; },
  });
  new ResizeObserver(() => {
    if (!box.clientWidth) return;
    if (pick() !== name) draw(pick());
    else tour.redrawn();
  }).observe(box);
}
