// What fills the terminal until the machine has started: a drawing in the
// terminal's letters that comes together as the machine does. draw(g, p, t)
// draws one frame on a grid of characters: p is how far the machine has got
// (0 to 1), t the time in seconds.
const BASES = "ACGT";
const PAIR = { A: "T", T: "A", C: "G", G: "C" };
const noise = (a, b = 0) => { // the same number from 0 to 1 for the same place
  const n = Math.sin(a * 127.1 + b * 311.7) * 43758.5453;
  return n - Math.floor(n);
};
const clamp = (n) => Math.min(1, Math.max(0, n));

// The name, five rows high
const GLYPHS = {
  n: ["    ", "### ", "#  #", "#  #", "#  #"], f: [" ##", "#  ", "## ", "#  ", "#  "], "-": ["  ", "  ", "##", "  ", "  "],
  g: [" ###", "#   ", "# ##", "#  #", " ###"], a: [" ## ", "#  #", "####", "#  #", "#  #"], 4: ["#  #", "#  #", "####", "   #", "   #"],
  h: ["#   ", "#   ", "### ", "#  #", "#  #"],
};
const NAME = [0, 1, 2, 3, 4].map((row) => [..."nf-ga4gh"].map((c) => GLYPHS[c][row]).join(" "));

export const ANIMATIONS = {
  // a double helix that turns, and takes its colour from left to right
  helix: { label: "DNA helix", cols: 46, rows: 15, draw(g, p, t) {
    const mid = 7, high = 5.4;
    for (let x = 0; x < 46; x++) {
      const turn = x * 0.27 + t * 1.3, y = Math.sin(turn) * high, near = Math.cos(turn);
      const base = BASES[Math.floor(noise(x) * 4)], edge = clamp(Math.min(x + 1, 46 - x) / 7);
      const color = x / 46 < p ? "accent" : "fg", dim = x / 46 < p ? 1 : 0.38;
      if (x % 2 === 0) for (let r = Math.ceil(mid - Math.abs(y)) + 1; r < mid + Math.abs(y) - 0.5; r++) g.put(x, r, "·", color, 0.4 * dim * edge);
      g.put(x, mid + y, base, color, (0.62 + 0.38 * near) * dim * edge, near > 0);
      g.put(x, mid - y, PAIR[base], color, (0.62 - 0.38 * near) * dim * edge, near < 0);
    }
  } },
  // a sequence being read, in which the name comes out
  decode: { label: "Sequence to name", cols: 46, rows: 13, draw(g, p, t) {
    const left = Math.floor((46 - NAME[0].length) / 2);
    for (let y = 0; y < 13; y++) for (let x = 0; x < 46; x++) {
      const on = NAME[y - 4]?.[x - left] === "#", n = noise(x, y);
      const found = on && p > 0.04 + 0.8 * (0.65 * (x / 46) + 0.35 * n);
      const base = BASES[Math.floor(noise(x + Math.floor(found ? 0 : t * 2.2 + n * 9) * 17, y) * 4)];
      const fade = clamp(Math.min(x + 1, 46 - x) / 6) * clamp(Math.min(y + 1, 13 - y) / 3.5);
      if (found) g.put(x, y, "█", "accent", 0.35), g.put(x, y, base, "accent", 1, true);
      else g.put(x, y, base, "fg", (0.08 + 0.1 * noise(x + Math.floor(t * 1.6 + n * 5), y)) * fade);
    }
  } },
  // drs.nf's way through the machine: the parts light up, and data goes round
  pipeline: { label: "Pipeline", cols: 44, rows: 11, draw(g, p, t) {
    const box = (x, y, w, name, from) => {
      const on = p >= from, color = on ? "accent" : "fg", a = on ? 1 : 0.35;
      g.text(x, y, `╭${"─".repeat(w - 2)}╮`, color, a * 0.7);
      g.text(x, y + 1, "│", color, a * 0.7), g.text(x + w - 1, y + 1, "│", color, a * 0.7);
      g.text(x, y + 2, `╰${"─".repeat(w - 2)}╯`, color, a * 0.7);
      g.text(x + Math.floor((w - name.length) / 2), y + 1, name, color, a, on);
    };
    const wire = (cells, from, delay) => {
      const on = p >= from, at = ((t * 9 + delay) % (cells.length + 8));
      cells.forEach(([x, y, c], i) => {
        const near = on ? clamp(1 - Math.abs(i - at) / 2.2) : 0;
        g.put(x, y, near > 0.75 ? "●" : c, on ? "accent" : "fg", on ? 0.35 + 0.65 * near : 0.2);
      });
    };
    const across = (x1, x2, y) => Array.from({ length: Math.abs(x2 - x1) + 1 }, (_, i) => [x1 + i * Math.sign(x2 - x1), y, "─"]);
    const down = (x, y1, y2) => Array.from({ length: y2 - y1 + 1 }, (_, i) => [x, y1 + i, "│"]);
    box(0, 0, 14, "drs-lite", 0.2), box(28, 0, 16, "nextflow", 0.02);
    box(0, 8, 14, "task", 0.75), box(28, 8, 16, "funnel", 0.5);
    wire(across(15, 26, 1), 0.2, 0), wire(down(36, 3, 7), 0.5, 4);
    wire(across(26, 15, 9), 0.75, 8), wire(down(7, 3, 7).reverse(), 0.9, 2);
  } },
  // the commands to try, typed at a prompt
  typing: { label: "Typing", cols: 30, rows: 3, draw(g, p, t) {
    const lines = ["nextflow run hello.nf", "nextflow run drs.nf"], each = 4.2;
    const line = lines[Math.floor(t / each) % lines.length], q = t % each;
    const n = Math.floor(q < 3.4 ? clamp(q / 1.6) * line.length : (1 - clamp((q - 3.4) / 0.5)) * line.length);
    g.text(0, 1, "➜", "accent", 0.9, true), g.text(2, 1, "~", "fg", 0.8, true);
    g.text(4, 1, line.slice(0, n), "fg", 0.6);
    if (q < 1.6 || q % 1 < 0.5) g.put(4 + n, 1, "█", "accent", 0.9);
  } },
};
export const DEFAULT = "helix";

// Draws in `canvas` until stopped. `paused` says when it needn't be seen.
export function startLoading(canvas, name = DEFAULT, paused = () => false) {
  const calm = matchMedia("(prefers-reduced-motion: reduce)");
  const { cols, rows, draw } = ANIMATIONS[name];
  const ctx = canvas.getContext("2d");
  let target = 0, p = 0, frame = 0, last = 0, first = true;
  function paint(time) {
    const { clientWidth: W, clientHeight: H } = canvas, ratio = Math.min(2, devicePixelRatio || 1);
    if (!W || !H) return;
    if (canvas.width !== Math.round(W * ratio) || canvas.height !== Math.round(H * ratio)) [canvas.width, canvas.height] = [W * ratio, H * ratio].map(Math.round);
    const css = getComputedStyle(canvas), colors = { fg: css.color, accent: css.getPropertyValue("--accent") };
    // as large as fits, up to a point; the pill is under it
    const w = Math.min(15, W * 0.94 / cols, H * 0.7 / rows / 1.55), h = w * 1.55;
    const left = (W - cols * w) / 2, top = (H - rows * h) * 0.44;
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, W, H);
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    const fonts = [400, 700].map((weight) => `${weight} ${w / 0.6}px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace`);
    let font; // setting it is slow, so only when it changes
    const put = (x, y, c, color = "fg", alpha = 1, bold = false) => {
      if (c === " " || alpha <= 0.01) return;
      ctx.globalAlpha = alpha;
      ctx.fillStyle = colors[color];
      if (font !== fonts[+bold]) ctx.font = font = fonts[+bold];
      ctx.fillText(c, left + (x + 0.5) * w, top + (y + 0.5) * h);
    };
    const text = (x, y, s, ...how) => [...s].forEach((c, i) => put(x + i, y, c, ...how));
    draw({ put, text }, p, time / 1000);
  }
  function tick(time) {
    frame = requestAnimationFrame(tick);
    if (time - last < 45 || (paused() && !first)) return; // about 20 a second
    p += (target - p) * (calm.matches ? 1 : Math.min(1, (time - last) / 250));
    last = time;
    first = false;
    paint(calm.matches ? 2000 : time);
  }
  frame = requestAnimationFrame(tick);
  return { progress: (to) => { target = to; }, stop: () => cancelAnimationFrame(frame) };
}
