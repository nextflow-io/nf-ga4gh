// What fills the terminal until the machine has started: a DNA double helix in
// the terminal's letters. It turns, and takes its colour from left to right as
// the machine comes together.
const BASES = "ACGT";
const PAIR = { A: "T", T: "A", C: "G", G: "C" };
const noise = (a) => { // the same number from 0 to 1 for the same place
  const n = Math.sin(a * 127.1) * 43758.5453;
  return n - Math.floor(n);
};
const clamp = (n) => Math.min(1, Math.max(0, n));

const COLS = 46, ROWS = 15;
// Draws one frame, a character at a time: p is how far the machine has got (0
// to 1), t the time in seconds.
function helix(put, p, t) {
  const mid = 7, high = 5.4;
  for (let x = 0; x < COLS; x++) {
    const turn = x * 0.27 + t * 1.3, y = Math.sin(turn) * high, near = Math.cos(turn);
    const base = BASES[Math.floor(noise(x) * 4)], edge = clamp(Math.min(x + 1, COLS - x) / 7);
    const color = x / COLS < p ? "accent" : "fg", dim = x / COLS < p ? 1 : 0.38;
    if (x % 2 === 0) for (let r = Math.ceil(mid - Math.abs(y)) + 1; r < mid + Math.abs(y) - 0.5; r++) put(x, r, "·", color, 0.4 * dim * edge);
    put(x, mid + y, base, color, (0.62 + 0.38 * near) * dim * edge, near > 0);
    put(x, mid - y, PAIR[base], color, (0.62 - 0.38 * near) * dim * edge, near < 0);
  }
}

// Draws in `canvas` until stopped. `paused` says when it needn't be seen.
export function startLoading(canvas, paused = () => false) {
  const calm = matchMedia("(prefers-reduced-motion: reduce)");
  const ctx = canvas.getContext("2d");
  let target = 0, p = 0, frame = 0, last = 0, first = true;
  function paint(time) {
    const { clientWidth: W, clientHeight: H } = canvas, ratio = Math.min(2, devicePixelRatio || 1);
    if (!W || !H) return;
    if (canvas.width !== Math.round(W * ratio) || canvas.height !== Math.round(H * ratio)) [canvas.width, canvas.height] = [W * ratio, H * ratio].map(Math.round);
    const css = getComputedStyle(canvas), colors = { fg: css.color, accent: css.getPropertyValue("--accent") };
    // as large as fits, up to a point; the pill is under it
    const w = Math.min(15, W * 0.94 / COLS, H * 0.7 / ROWS / 1.55), h = w * 1.55;
    const left = (W - COLS * w) / 2, top = (H - ROWS * h) * 0.44;
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, W, H);
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    const fonts = [400, 700].map((weight) => `${weight} ${w / 0.6}px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace`);
    let font; // setting it is slow, so only when it changes
    const put = (x, y, c, color, alpha, bold = false) => {
      ctx.globalAlpha = alpha;
      ctx.fillStyle = colors[color];
      if (font !== fonts[+bold]) ctx.font = font = fonts[+bold];
      ctx.fillText(c, left + (x + 0.5) * w, top + (y + 0.5) * h);
    };
    helix(put, p, time / 1000);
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
