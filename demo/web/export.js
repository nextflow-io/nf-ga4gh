// The Diagram tab's run as a picture to keep: an animated SVG, small and sharp,
// for a README, or a GIF for where that can't go. A copy of the diagram, out of
// sight, is put in the pose of each step and read into nodes, each with where it
// is and how much it shows at any time; both formats are written from those.
import { text } from "./files.js";
import { showDiagram } from "./diagram.js";
import { part, soft } from "./tour.js";

const W = 728, TOP = 46, END = 1.8; // px: as wide as the diagram, and room for a line over it; s: all of it, at the end
const FADE = 0.25; // s, for a part to light up
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => `&#${c.charCodeAt()};`);
const round = (n) => Math.round(n * 100) / 100;

// What the page's style sheet says of an element, as attributes, but for what is so anyway
const PROPS = { fill: "rgb(0, 0, 0)", "fill-opacity": "1", stroke: "none", "stroke-width": "1px", "stroke-opacity": "1", "stroke-dasharray": "none",
  "stroke-linecap": "butt", "stroke-linejoin": "miter", opacity: "1", filter: "none", "stop-color": "rgb(0, 0, 0)", "flood-color": "rgb(0, 0, 0)", "flood-opacity": "1" };
const TEXT = { "font-family": "", "font-size": "", "font-weight": "400", "letter-spacing": "normal", "text-anchor": "start" };
// color-mix() computes to what few programs besides browsers can read
const plain = (value) => value.replace(/color\(srgb ([\d.e-]+) ([\d.e-]+) ([\d.e-]+)(?: \/ ([\d.]+))?\)/g,
  (_, r, g, b, a) => `rgba(${[r, g, b].map((n) => Math.round(n * 255)).join(", ")}, ${a ?? 1})`).replace(/^rgba\((.*), 1\)$/, "rgb($1)").replaceAll('"', "'");

function styled(el, icons) {
  const copy = el.cloneNode(true), all = [el, ...el.querySelectorAll("*")], copies = [copy, ...copy.querySelectorAll("*")];
  all.forEach((from, i) => {
    const to = copies[i], css = getComputedStyle(from);
    for (const a of ["class", "style", "filter", "data-step", "data-box", "data-color", "aria-hidden"]) to.removeAttribute(a);
    if (from.closest("svg use, svg svg svg")) return;
    for (const [prop, usual] of Object.entries(from.localName === "text" ? { ...PROPS, ...TEXT } : PROPS)) {
      const value = css.getPropertyValue(prop);
      if (!value || value === usual || (i === 0 && prop === "opacity") || (prop === "stroke-width" && css.stroke === "none")) continue;
      if (prop === "filter" && !from.hasAttribute("filter")) continue;
      if (/^(stop|flood)/.test(prop) && !/^(stop|feDropShadow)$/.test(from.localName)) continue;
      to.setAttribute(prop, plain(value));
    }
  });
  // an icon is in a file of its own
  for (const use of copy.querySelectorAll("use")) {
    const symbol = icons.getElementById(use.getAttribute("href").split("#")[1].replace(/^icon-/, "")), svg = use.parentNode;
    for (const { name, value } of symbol.attributes) if (name !== "id") svg.setAttribute(name, value);
    svg.setAttribute("color", plain(getComputedStyle(el).stroke));
    use.replaceWith(...[...symbol.childNodes].map((n) => document.importNode(n, true)));
  }
  return new XMLSerializer().serializeToString(copy).replaceAll(' xmlns="http://www.w3.org/2000/svg"', "");
}

// The caption's box and words, each where the page has put it
function words(callout, x0, y0) {
  const pen = document.createElement("canvas").getContext("2d"), out = [];
  const walk = document.createTreeWalker(callout, NodeFilter.SHOW_TEXT), range = document.createRange();
  for (let node; (node = walk.nextNode());) {
    const css = getComputedStyle(node.parentElement);
    pen.font = `${css.fontWeight} ${css.fontSize} ${css.fontFamily}`;
    const up = pen.measureText("x").fontBoundingBoxAscent;
    if (node.parentElement.localName === "i") {
      const r = node.parentElement.getBoundingClientRect();
      out.push(`<circle cx="${round(r.x - x0 + r.width / 2)}" cy="${round(r.y - y0 + r.height / 2)}" r="${round(r.width / 2)}" fill="${plain(css.backgroundColor)}"/>`);
    }
    let run = null; // of words on one line
    const done = () => run && out.push(`<text x="${round(run.x - x0)}" y="${round(run.y - y0 + up)}" textLength="${round(run.r - run.x)}" font-family="${esc(plain(css.fontFamily))}" font-size="${css.fontSize}" font-weight="${css.fontWeight}" fill="${plain(css.color)}">${esc(run.text)}</text>`);
    for (const m of node.data.matchAll(/\S+/g)) {
      range.setStart(node, m.index);
      range.setEnd(node, m.index + m[0].length);
      const r = range.getClientRects()[0];
      if (!r) continue;
      if (run && Math.abs(run.y - r.y) < 2) Object.assign(run, { text: `${run.text} ${m[0]}`, r: r.right });
      else {
        done();
        run = { text: m[0], x: r.x, y: r.y, r: r.right };
      }
    }
    done();
  }
  return out.join("");
}

// The run as nodes: { inner, at(t) } with at's { o, x, y, sx, sy }, or { inner, on(t) }
// for one that is there or not, or { inner } that stays, in groups that share an at
async function film(story, { command, state }) {
  const icons = new DOMParser().parseFromString(await text("icons.svg"), "image/svg+xml");
  const box = Object.assign(document.createElement("div"), { id: "export" }), player = document.createElement("div");
  box.ariaHidden = "true";
  box.inert = true;
  player.innerHTML = '<button class="diagram-play"></button><div class="timeline"><div class="scrubber"><div class="track"></div><div class="handle"></div></div><div class="chapters"></div></div>';
  document.body.append(box);
  try {
    const { legs } = story, n = legs.length;
    const seconds = Math.max(1.2, Math.min(2.6, 45 / n)), length = n * seconds + END;
    const tour = await showDiagram(box, player, document.createElement("button"),
      { ...story, legs: [...legs], prefix: "export-", over: true, loop: false, shown: undefined });
    const legAt = (t) => Math.min(n, Math.floor(t / seconds + 1e-6)), into = (t) => t / seconds - legAt(t);
    const open = (q) => soft(part(q, 0.24, 0.36)) * (1 - soft(part(q, 0.8, 0.88)));
    const styleOf = (el) => getComputedStyle(el);

    let looks, over = [], under = [], base;
    for (let i = 0; i <= n; i++) {
      const { parts, message, callout, stem, faded } = tour.pose(i);
      looks ??= parts.map((p) => ({ item: p.item, now: p.now, inks: [], lights: [] }));
      base ??= box.querySelector("svg");
      parts.forEach((p, k) => {
        looks[k].inks.push(styled(p.ink, icons));
        const made = p.item.made ? story.made(p.item, Math.min(i, n - 1)) : -1;
        looks[k].lights.push({ to: p.lightTo, made: i === n && made < n ? -1 : made, hides: faded.includes(p) });
      });
      if (!message) continue;
      const mine = (t) => legAt(t) === i;
      const ends = [0, 1].map((k) => {
        message.move(k);
        return message.el.style.transform.match(/-?[\d.]+(?=px)/g).map(Number);
      });
      under.push({ inner: styled(message.el, icons).replace(/^<svg[^>]*>|<\/svg>$/g, ""), at: (t) => {
        const q = mine(t) ? into(t) : 0, k = 0.5 * soft(part(q, 0, 0.26)) + 0.5 * soft(part(q, 0.84, 1));
        return { o: mine(t) ? 1 : 0, x: ends[0][0] + (ends[1][0] - ends[0][0]) * k, y: ends[0][1] + (ends[1][1] - ends[0][1]) * k };
      } });
      const o = box.getBoundingClientRect();
      if (!stem.hidden) {
        const s = stem.getBoundingClientRect();
        over.push({ inner: `<rect x="${round(s.x - o.x)}" y="${round(s.y - o.y)}" width="${round(s.width)}" height="${round(s.height)}" fill="${plain(styleOf(stem).backgroundColor)}"/>`,
          at: (t) => ({ o: mine(t) ? part(open(into(t)), 0.7, 1) : 0 }) });
      }
      callout.style.transform = "none";
      const c = callout.getBoundingClientRect(), css = styleOf(callout), [ox, oy] = css.transformOrigin.split(" ").map(parseFloat);
      const x = c.x - o.x, y = c.y - o.y;
      over.push({ inner: `<rect x=".75" y=".75" width="${round(c.width - 1.5)}" height="${round(c.height - 1.5)}" rx="8" fill="${plain(css.backgroundColor)}" stroke="${plain(css.borderTopColor)}" stroke-width="1.5"/>${words(callout, c.x, c.y)}`,
        at: (t) => {
          const k = mine(t) ? open(into(t)) : 0, sx = 0.35 + 0.65 * k, sy = 0.3 + 0.7 * k;
          return { o: part(k, 0, 0.25), x: x + ox * (1 - sx), y: y + oy * (1 - sy), sx, sy };
        } });
    }

    const nodes = looks.filter(({ now }) => now.at(-1)).map(({ item, now, inks, lights }) => {
      // how lit it is changes as a step begins, and for a file, when it is made
      const changes = lights.flatMap(({ to, made }, i) => (made === i ? [[i * seconds, 0.08], [(i + 0.3) * seconds, to]] : [[i * seconds, i > made ? to : 0.08]]));
      const light = (t) => {
        let value = changes.at(-1)[1];
        for (const [when, to] of changes) if (t >= when) value += (to - value) * part(t, when, when + FADE);
        return value;
      };
      const kinds = [...new Set(inks)];
      const inner = kinds.length === 1 ? [{ inner: inks[0] }] : kinds.map((ink) => ({ inner: ink, on: (t) => inks[legAt(t)] === ink }));
      return { kind: item.kind, x: item.kind === "g" ? now[0] : 0, y: item.kind === "g" ? now[1] : 0, inner,
        at: (t) => ({ o: light(t) * (lights[legAt(t)].hides ? 1 - open(into(t)) : 1) }) };
    });
    const of = (kind) => nodes.filter((node) => node.kind === kind);

    // the frame around it: the command, and a timeline
    const page = styleOf(document.body), H = Number(base.getAttribute("viewBox").split(" ")[3]);
    const mono = "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace", sans = plain(page.fontFamily);
    const step = legs.map(({ color }) => ({ green: "#15803d", blue: "#2563eb", amber: "#b45309" })[color]);
    const gap = n > 20 ? 1.5 : 3, w = (W - 16 + gap) / n - gap, bar = TOP + H + 8;
    // under it, its steps, as the page has them: a number each, and a name where there is room
    const steps = n && story.chapters.length <= 18 ? story.chapters : [], named = steps.length <= 10, under2 = bar + 20, foot = steps.length ? (named ? 44 : 26) : 0;
    const quiet = plain(styleOf(document.querySelector(".hint")).color);
    const chapter = ([title, i, many], on) => {
      const x = round(8 + i * (w + gap) + (many * (w + gap) - gap) / 2), { number = legs[i].step } = legs[i];
      const words = (y, size, weight, fill, text) => `<text x="${x}" y="${y}" text-anchor="middle" font-family="${esc(sans)}" font-size="${size}" font-weight="${weight}" fill="${fill}">${esc(text)}</text>`;
      return `<circle cx="${x}" cy="${under2}" r="9" fill="${step[i]}"${on ? "" : ' fill-opacity=".22"'}/>${words(under2 + 3.9, 11, 600, on ? "#fff" : quiet, number)}`
        + (named && many * (w + gap) > 42 ? words(under2 + 24, 12, on ? 600 : 400, on ? plain(page.color) : quiet, title) : "");
    };
    const current = ([, i, many]) => (t) => t >= i * seconds && t < (i + many) * seconds;
    const segment = (i, more = "") => `<rect ${more} y="0" width="${round(w)}" height="5" rx="${Math.min(2.5, w / 2)}" fill="${step[i]}"`;
    const statics = [...base.children].filter((el) => !/^(title|desc|style)$/.test(el.localName)).map((el) => styled(el, icons)).join("");
    return {
      length, width: W, height: bar + 17 + foot, title: `${command}: ${state}`,
      nodes: [
        { inner: `<rect width="${W}" height="${bar + 17 + foot}" rx="12" fill="${plain(page.backgroundColor)}"/>`
          + `<text x="10" y="29" font-family="${mono}" font-size="15" font-weight="600" fill="${plain(page.color)}">${esc(command)}</text>`
          + `<text x="${W - 10}" y="29" text-anchor="end" font-family="${esc(sans)}" font-size="13" fill="${quiet}">${esc(state)}</text>`
          + legs.map((_, i) => `<g transform="translate(${round(8 + i * (w + gap))} ${bar})">${segment(i)} fill-opacity=".25"/></g>`).join("") },
        ...legs.map((_, i) => ({ inner: `${segment(i)}/>`, at: (t) => ({ o: t > i * seconds ? 1 : 0, x: 8 + i * (w + gap), y: bar, sx: Math.max(0.01, part(t, i * seconds, (i + 1) * seconds)), sy: 1 }) })),
        ...steps.flatMap((one) => [{ inner: chapter(one, false), on: (t) => !current(one)(t) }, { inner: chapter(one, true), on: current(one) }]),
        { y: TOP, inner: [{ inner: statics }, ...of("wire"), ...under, ...of("rect"), ...of("g"), ...over] },
      ],
    };
  } finally {
    box.remove();
  }
}

const transform = ({ x = 0, y = 0, sx = 1, sy = 1 }, unit = "") =>
  `translate(${round(x)}${unit}${unit ? ", " : " "}${round(y)}${unit})${sx === 1 && sy === 1 ? "" : ` scale(${round(sx * 100) / 100}${unit ? ", " : " "}${round(sy * 100) / 100})`}`;

const sheet = ({ width, height, title }, style, inner, scale = 1) =>
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" width="${width * scale}" height="${height * scale}" role="img"><title>${esc(title)}</title>${style}${inner}</svg>\n`;

// How it all looks at one time
function still(film, t, scale) {
  const draw = (node) => {
    if (typeof node.inner === "string" && !node.at && !node.on) return node.inner;
    if (node.on && !node.on(t)) return "";
    const now = node.at?.(t) ?? { o: 1 };
    if (now.o < 0.01) return "";
    const inner = typeof node.inner === "string" ? node.inner : node.inner.map(draw).join("");
    return `<g${now.o < 0.995 ? ` opacity="${round(now.o)}"` : ""} transform="${transform({ x: node.x, y: node.y, ...now })}">${inner}</g>`;
  };
  return sheet(film, "", film.nodes.map(draw).join(""), scale);
}

export async function toSvg(story, about) {
  const it = await film(story, about), rules = new Map(), STEP = 0.05;
  const times = Array.from({ length: Math.round(it.length / STEP) + 1 }, (_, i) => Math.min(it.length - 1e-4, i * STEP));
  const percent = (t) => `${Math.round(t / it.length * 1e5) / 1e3}%`;
  const animated = (frames, how) => {
    if (!rules.has(frames + how)) rules.set(frames + how, `a${rules.size}`);
    return ` class="${rules.get(frames + how)}"`;
  };
  // the times at which it isn't just on its way from the one before to the next
  function bends(values) {
    const keep = [0];
    for (let i = 1; i < values.length - 1; i++) {
      const from = keep.at(-1), next = values[i + 1];
      const straight = values[from].every((a, k) => {
        for (let j = from + 1; j <= i; j++) if (Math.abs(a + (next[k] - a) * (j - from) / (i + 1 - from) - values[j][k]) > (k ? 0.12 : 0.012)) return false;
        return true;
      });
      if (!straight) keep.push(i);
    }
    return [...keep, values.length - 1];
  }
  const draw = (node) => {
    if (typeof node.inner === "string" && !node.at && !node.on) return node.inner;
    const inner = typeof node.inner === "string" ? node.inner : node.inner.map(draw).join("");
    if (node.on) {
      const on = times.map(node.on);
      const frames = on.map((o, i) => (i && o === on[i - 1] ? "" : `${percent(times[i])}{opacity:${+o}}`)).join("");
      return `<g opacity="${+on.at(-1)}"${animated(frames, " step-end")}>${inner}</g>`;
    }
    const at = `transform="${transform({ x: node.x, y: node.y })}"`;
    if (!node.at) return `<g ${at}>${inner}</g>`;
    const states = times.map(node.at), last = states.at(-1), moves = "x" in last;
    // what can't be seen needn't move
    const values = states.map(({ o, x = 0, y = 0, sx = 1, sy = 1 }) => (moves ? [o, x, y, sx * 100, sy * 100] : [o]));
    const keys = bends(values);
    const frames = values.every((v) => v[0] === values[0][0]) && !moves ? "" : keys.map((i) => `${percent(i === times.length - 1 ? it.length : times[i])}{opacity:${round(states[i].o)}${moves ? `;transform:${transform(states[i], "px")}` : ""}}`).join("");
    const g = `<g opacity="${round(last.o)}"${moves ? ` transform="${transform(last)}"` : ""}${frames && animated(frames, "")}>${inner}</g>`;
    return moves ? g : `<g ${at}>${g}</g>`;
  };
  const inner = it.nodes.map(draw).join("");
  const css = [...rules].map(([frames, id]) => {
    const how = frames.endsWith(" step-end") ? "step-end" : "linear";
    return `@keyframes ${id}{${frames.replace(/ step-end$/, "")}}.${id}{animation:${id} ${round(it.length)}s ${how} infinite}`;
  }).join("");
  const svg = sheet(it, `<style>${css}@media (prefers-reduced-motion:reduce){*{animation:none!important}}</style>`, inner);
  return new Blob([svg], { type: "image/svg+xml" });
}

export async function toGif(story, about, progress = () => {}) {
  const FRAME = 0.08, SCALE = 1.5; // s; GIFs count in 1/100 s
  const it = await film(story, about), width = Math.round(it.width * SCALE), height = Math.round(it.height * SCALE);
  const shots = []; // the frames that differ, and how long each is there
  for (let t = 0; t < it.length - FRAME / 2; t += FRAME) {
    const svg = still(it, t, SCALE);
    if (shots.at(-1)?.svg === svg) shots.at(-1).delay += FRAME * 100;
    else shots.push({ svg, delay: FRAME * 100 });
  }
  const canvas = Object.assign(document.createElement("canvas"), { width, height }), pen = canvas.getContext("2d", { willReadFrequently: true });
  pen.fillStyle = getComputedStyle(document.body).backgroundColor;
  const pixels = async (svg) => {
    const image = new Image(width, height), url = URL.createObjectURL(new Blob([svg], { type: "image/svg+xml" }));
    try {
      image.src = url;
      await image.decode();
      pen.fillRect(0, 0, width, height);
      pen.drawImage(image, 0, 0, width, height);
    } finally {
      URL.revokeObjectURL(url);
    }
    return new Uint32Array(pen.getImageData(0, 0, width, height).data.buffer);
  };
  const colors = new Palette();
  for (let i = 0; i < 12; i++) colors.count(await pixels(shots[Math.floor((i + 0.5) / 12 * shots.length)].svg));
  colors.choose();
  const gif = new Gif(width, height, colors.list);
  let before = null;
  for (const [i, { svg, delay }] of shots.entries()) {
    const now = await pixels(svg);
    gif.frame(now, before, colors, Math.round(delay));
    before = now;
    progress((i + 1) / shots.length);
    await new Promise((resolve) => setTimeout(resolve)); // the page goes on
  }
  return gif.end();
}

// The colours that are used most; others become the nearest of them
class Palette {
  counts = new Map(); list = []; index = new Map();
  count(pixels) { for (const px of pixels) this.counts.set(px, (this.counts.get(px) ?? 0) + 1); }
  choose() {
    // one of a kind for each small range, so that shades of one colour don't take every place
    const ranges = new Map();
    for (const [px, n] of this.counts) {
      const key = px & 0xf8f8f8, best = ranges.get(key);
      if (!best) ranges.set(key, { px, n, most: n });
      else {
        best.n += n;
        if (n > best.most) [best.px, best.most] = [px, n];
      }
    }
    this.list = [...ranges.values()].sort((a, b) => b.n - a.n).slice(0, 255).map(({ px }) => [px & 255, (px >> 8) & 255, (px >> 16) & 255]);
    this.counts.clear();
  }
  of(px) {
    let found = this.index.get(px);
    if (found !== undefined) return found;
    const r = px & 255, g = (px >> 8) & 255, b = (px >> 16) & 255;
    let least = Infinity;
    this.list.forEach(([r2, g2, b2], i) => {
      const far = 3 * (r - r2) ** 2 + 6 * (g - g2) ** 2 + (b - b2) ** 2;
      if (far < least) [least, found] = [far, i];
    });
    this.index.set(px, found);
    return found;
  }
}

// GIF89a: each frame has only the part of the picture that changed, and in it,
// what didn't is transparent (colour 255)
class Gif {
  chunks = [];
  constructor(width, height, colors) {
    this.width = width;
    this.height = height;
    const table = new Uint8Array(768);
    colors.forEach((color, i) => table.set(color, i * 3));
    this.chunks.push(new TextEncoder().encode("GIF89a"), new Uint8Array([...this.#word(width), ...this.#word(height), 0xf7, 0, 0]), table,
      new Uint8Array([0x21, 0xff, 11, ...new TextEncoder().encode("NETSCAPE2.0"), 3, 1, 0, 0, 0])); // for ever
  }
  #word(n) { return [n & 255, n >> 8]; }
  frame(now, before, colors, delay) {
    const { width, height } = this;
    let [left, top, right, bottom] = [0, 0, width - 1, height - 1];
    if (before) {
      [left, top, right, bottom] = [width, height, 0, 0];
      for (let y = 0, i = 0; y < height; y++) for (let x = 0; x < width; x++, i++) {
        if (now[i] === before[i]) continue;
        if (x < left) left = x;
        if (x > right) right = x;
        if (y < top) top = y;
        bottom = y;
      }
      if (left > right) [left, top, right, bottom] = [0, 0, 0, 0];
    }
    const w = right - left + 1, h = bottom - top + 1, out = new Uint8Array(w * h);
    for (let y = 0, o = 0; y < h; y++) for (let x = 0, i = (top + y) * width + left; x < w; x++, i++, o++) {
      out[o] = before && now[i] === before[i] ? 255 : colors.of(now[i]);
    }
    this.chunks.push(new Uint8Array([0x21, 0xf9, 4, 5, ...this.#word(delay), 255, 0, 0x2c, ...this.#word(left), ...this.#word(top), ...this.#word(w), ...this.#word(h), 0, 8]), this.#lzw(out), new Uint8Array(1));
  }
  // in blocks of up to 255 bytes, each after its length
  #lzw(data) {
    let out = new Uint8Array(4096), at = 1, start = 0, bits = 0, held = 0, size = 9, next = 258;
    const byte = (b) => {
      if (at + 2 > out.length) {
        const more = new Uint8Array(out.length * 2);
        more.set(out);
        out = more;
      }
      out[at++] = b;
      if (at - start === 256) {
        out[start] = 255;
        start = at++;
      }
    };
    const code = (c) => {
      held |= c << bits;
      for (bits += size; bits >= 8; bits -= 8, held >>>= 8) byte(held & 255);
    };
    let table = new Map();
    code(256);
    let prefix = data[0];
    for (let i = 1; i < data.length; i++) {
      const key = prefix << 8 | data[i], known = table.get(key);
      if (known !== undefined) {
        prefix = known;
        continue;
      }
      code(prefix);
      if (next === 4096) {
        code(256);
        [table, next, size] = [new Map(), 258, 9];
      } else {
        if (next === 1 << size) size++;
        table.set(key, next++);
      }
      prefix = data[i];
    }
    code(prefix);
    code(257);
    if (bits) byte(held & 255);
    out[start] = at - start - 1;
    return out.slice(0, out[start] ? at : start);
  }
  end() {
    return new Blob([...this.chunks, new Uint8Array([0x3b])], { type: "image/gif" });
  }
}
