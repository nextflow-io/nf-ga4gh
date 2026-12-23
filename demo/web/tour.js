// The run of drs.nf, step by step, over the diagram: a message goes along the
// step's arrow, stops halfway to open into a caption, and goes on. The step's
// parts are lit and the rest fade; a timeline under the diagram plays, pauses
// and goes back and forth. One clock moves all of it.
const name = (color) => (text) => `<b class="${color}">${text}</b>`;
const [G, B, A] = [name("green"), name("blue"), name("amber")];
// also: what else has a part in it
const LEGS = [
  { step: 1, color: "green", icon: "search", label: "sequences.fa?", between: ["drs-client", "drs"], say: `The ${G("DRS client")} asks ${G("drs-lite")} for the input object.` },
  { step: 2, color: "green", icon: "file-text", label: "sequences.fa", between: ["drs-client", "drs"], also: ["work", "files"], say: `${G("drs-lite")} sends the file, and Nextflow stages it for the task.` },
  { step: 3, color: "blue", icon: "clipboard-list", label: "GC_CONTENT", between: ["tes-client", "tes"], say: `The ${B("TES client")} posts the task to ${B("Funnel")}.` },
  { step: 4, color: "blue", icon: "player-play", label: "run", between: ["tes", "task"], say: `${B("Funnel")} runs ${B("GC_CONTENT")}, which reads sequences.fa.` },
  { step: 5, color: "blue", icon: "file-plus", label: "write", between: ["task", "work"], say: `${B("GC_CONTENT")} writes sequences.gc.tsv to the ${A("work directory")}.` },
  { step: 6, color: "blue", icon: "help", label: "done?", between: ["tes-client", "tes"], say: `The ${B("TES client")} asks ${B("Funnel")} if the task is done.` },
  { step: 6, color: "blue", icon: "circle-check", label: "COMPLETE", answer: true, between: ["tes-client", "tes"], say: `${B("Funnel")} answers: COMPLETE.` },
  { step: 7, color: "amber", icon: "upload", label: "sequences.gc.tsv", between: ["nextflow", "drs"], also: ["work", "files"], say: `${A("Nextflow")} publishes the result, a new object in ${G("drs-lite")}.` },
];
const CHAPTERS = [["Ask", 0, 1], ["Get", 1, 1], ["Submit", 2, 1], ["Run", 3, 1], ["Write", 4, 1], ["Check", 5, 2], ["Publish", 7, 1]]; // name, first leg, how many
const SECONDS = 3.4; // a leg takes

const plain = (leg) => leg.say.replace(/<.*?>/g, "");
const icon = (id, attrs = 'class="icon"') => `<svg ${attrs} aria-hidden="true"><use href="icons.svg#${id}"/></svg>`;
const part = (q, from, to) => Math.min(1, Math.max(0, (q - from) / (to - from)));
const soft = (t) => (t < 0.5 ? 2 * t * t : 1 - 2 * (1 - t) ** 2);

export function startTour(box, player, drawing) {
  const calm = matchMedia("(prefers-reduced-motion: reduce)");
  const [play, bar, track, handle, chapters] = ["#diagram-play", ".scrubber", ".track", ".handle", ".chapters"].map((s) => player.querySelector(s));
  const add = (parent, className) => parent.appendChild(Object.assign(document.createElement("div"), { className }));
  const stem = add(box, "stem"), callout = add(box, "callout"), announce = add(player.querySelector(".timeline"), "announce");
  stem.ariaHidden = callout.ariaHidden = "true"; // announce has the words
  announce.setAttribute("aria-live", "polite");

  let at = 0, q = 0;       // the leg, and how far into it
  let playing = true, held = false; // held: play up to the caption, and stay there
  let dragging = false, shown = 0; // shown: where the handle is, which follows the time
  let message, under = [], stale = true, frame = 0, last = 0; // under: the number that a caption stands in for

  // ---- the clock, which runs only while the diagram can be seen
  function tick(time) {
    // the first frame's time can be from just before it was asked for
    const dt = part((time - last) / 1000, 0, 0.1) * 0.1;
    last = time;
    if (playing && !dragging && !calm.matches && !drawing.moving) {
      q += dt / SECONDS;
      if (held && q >= 0.5) {
        q = 0.5;
        setPlaying(false);
      } else if (q >= 1) {
        q -= 1;
        at = (at + 1) % LEGS.length;
        stale = true;
      }
    }
    if (stale && !drawing.moving) {
      stale = false;
      begin();
    }
    render(dt);
    frame = requestAnimationFrame(tick);
  }
  new IntersectionObserver(([{ isIntersecting }]) => {
    cancelAnimationFrame(frame);
    if (!isIntersecting) return;
    last = performance.now();
    frame = requestAnimationFrame(tick);
  }).observe(box);

  function render(dt) {
    for (const p of drawing.parts) {
      const { made } = p.item, { step } = LEGS[at];
      // a file is there from the moment that its step makes it
      const there = !made || step > made || (step === made && (calm.matches || q > 0.3));
      const to = there ? p.lightTo ?? 1 : 0.08;
      if (p.light === to) continue;
      p.light = calm.matches || Math.abs(to - p.light) < 0.02 ? to : p.light + (to - p.light) * Math.min(1, dt * 9);
      p.el.style.opacity = p.now.at(-1) * p.light;
    }
    // to the middle, open, close, and on
    const open = calm.matches ? 1 : soft(part(q, 0.24, 0.36)) * (1 - soft(part(q, 0.8, 0.88)));
    message.el.style.display = drawing.moving || calm.matches ? "none" : "";
    message.move(0.5 * soft(part(q, 0, 0.26)) + 0.5 * soft(part(q, 0.84, 1)));
    callout.style.opacity = drawing.moving ? 0 : part(open, 0, 0.25);
    callout.style.transform = `scale(${0.35 + 0.65 * open}, ${0.3 + 0.7 * open})`;
    if (!drawing.moving) for (const p of under) p.el.style.opacity = p.light * (1 - open);
    stem.style.opacity = drawing.moving ? 0 : part(open, 0.7, 1);
    // the handle glides to a step that was picked, and stays under a finger
    const time = at + q;
    shown = dragging || calm.matches || Math.abs(time - shown) < 0.02 ? time : shown + (time - shown) * Math.min(1, dt * 12);
    handle.style.transform = `translateX(${shown / LEGS.length * bar.clientWidth}px)`;
    handle.dataset.color = LEGS[Math.min(LEGS.length - 1, Math.floor(shown))].color;
    CHAPTERS.forEach(([, i, n], c) => { track.children[c].firstChild.style.transform = `scaleX(${part(shown, i, i + n)})`; });
    bar.setAttribute("aria-valuenow", time.toFixed(1));
  }

  // ---- a leg begins, or the drawing under it has changed
  function begin() {
    const leg = LEGS[at];
    box.dataset.color = callout.dataset.color = stem.dataset.color = leg.color;
    for (const p of drawing.parts) {
      const { step, kind } = p.item;
      p.ink.classList.toggle("new", p.item.made === leg.step);
      p.ink.classList.toggle("on", step ? step === leg.step : kind === "rect" && leg.between.includes(p.item.in));
      p.el.style.opacity = p.now.at(-1) * p.light;
      p.lightTo = lit(p.item, leg) ? 1 : step || kind === "wire" ? 0.28 : 0.4;
      if (kind !== "wire") continue;
      // the arrowhead lights up too, at the other end for an answer
      const on = step === leg.step, head = on ? `url(#arrow-${leg.color})` : "url(#arrow)";
      const ends = { "marker-end": on && leg.answer ? null : head, "marker-start": p.item.both || (on && leg.answer) ? head : null };
      for (const [end, value] of Object.entries(ends)) value ? p.el.setAttribute(end, value) : p.el.removeAttribute(end);
    }
    for (const b of chapters.children) {
      if (LEGS[b.dataset.leg].step === leg.step) b.setAttribute("aria-current", "step");
      else b.removeAttribute("aria-current");
    }
    bar.setAttribute("aria-valuetext", `Step ${leg.step}: ${plain(leg)}`);
    message = drawMessage(leg);
    callout.innerHTML = `<i>${leg.step}</i> ${leg.say}`;
    place(leg);
  }

  function lit(item, { step, between, also = [] }) {
    if (item.step) return item.step === step;
    if (also.includes(item.in)) return true;
    if (item.kind === "wire") return false;
    if (item.shadow) return true; // the boxes stay solid: the messages pass behind them
    const { view } = drawing, inside = item.in;
    return between.includes(inside) || (inside === "nextflow" && between.some((b) => b.endsWith("client")))
      || inside === view // what has been opened is being read
      || (view === "nextflow" && inside.endsWith("client")) || (view === "task" && inside === "work");
  }

  const wire = ({ step }) => drawing.parts.find((p) => p.item.kind === "wire" && p.item.step === step);

  function drawMessage(leg) {
    const [a, b, c, d] = wire(leg).now;
    const [x1, y1, x2, y2] = leg.answer ? [c, d, a, b] : [a, b, c, d];
    const across = y1 === y2, long = Math.hypot(x2 - x1, y2 - y1);
    let w = leg.label.length * 6 + 28;
    const text = across && long > w + 50; // else there is only room for the icon
    if (!text) w = 19;
    // clear of the label over a long arrow; the last one has less room under it
    const low = across && long > 150 ? (leg.step === 7 ? 1 : 3.2) : 0, h = low ? 16 : 19;
    // from behind one box to behind the other
    const out = w / 2 + 5, dx = Math.sign(x2 - x1) * out, dy = Math.sign(y2 - y1) * out;
    drawing.layer.innerHTML = `<svg class="piece message" viewBox="0 0 10 10" data-color="${leg.color}"><rect x="${-w / 2}" y="${-h / 2}" width="${w}" height="${h}" rx="${h / 2}"/>`
      + icon(leg.icon, `x="${text ? -w / 2 + 5 : -6}" y="-6" width="12" height="12"`)
      + (text ? `<text class="mono" x="${-w / 2 + 21}" y="3.5">${leg.label}</text>` : "") + "</svg>";
    const el = drawing.layer.firstChild;
    const { scale } = drawing;
    const move = (k) => { el.style.transform = `translate(${(x1 - dx + (x2 - x1 + 2 * dx) * k) * scale}px, ${(y1 - dy + low + (y2 - y1 + 2 * dy) * k) * scale}px)`; };
    return { el, move };
  }

  // ---- where the caption opens: on its arrow where that is long enough to
  // show at both ends, else beside it, over as little as possible
  function place(leg) {
    const [x1, y1, x2, y2] = wire(leg).now.map((n) => n * drawing.scale);
    const mx = (x1 + x2) / 2, my = (y1 + y2) / 2, across = y1 === y2, long = Math.abs(x2 - x1);
    const onArrow = long > 150;
    callout.style.maxWidth = onArrow ? `${long - 34}px` : across ? "" : `${Math.min(235, mx - 26)}px`;
    const w = callout.offsetWidth, h = callout.offsetHeight, W = box.clientWidth, H = box.clientHeight;
    let best = { x: Math.min(W - w - 8, Math.max(8, mx - w / 2)), y: onArrow ? my - h / 2 : my + 18 };
    stem.hidden = onArrow;
    // step 5's arrow is too short for its number and the message
    under = onArrow || leg.step === 5 ? drawing.parts.filter((p) => p.item.kind === "g" && p.item.step === leg.step) : [];
    if (!onArrow) {
      const o = box.getBoundingClientRect(), things = [];
      const thing = (el, weight) => {
        const r = el.getBoundingClientRect();
        things.push({ x: r.x - o.x, y: r.y - o.y, r: r.right - o.x, b: r.bottom - o.y, weight });
      };
      for (const { ink: el, item, now } of drawing.parts) {
        if (!now.at(-1) || item.shadow || (item.kind === "rect" && !item.in.endsWith("client"))) continue;
        const near = leg.between.includes(item.in);
        thing(el, item.step === leg.step || item.made === leg.step ? 8 : item.kind === "wire" ? 0.3 : item.kind === "rect" ? (near ? 0.6 : 0.05) : !near ? 1 : el.querySelector(".small") ? 1.2 : 4);
      }
      for (const el of box.querySelectorAll("svg > text")) thing(el, 3); // the headings around the boxes
      const overlap = (x, y, t) => Math.max(0, Math.min(x + w, t.r) - Math.max(x, t.x)) * Math.max(0, Math.min(y + h, t.b) - Math.max(y, t.y));
      let least = Infinity;
      const offer = (x, y, away) => {
        if (x < 6 || y < 6 || x + w > W - 6 || y + h > H - 6) return;
        const cost = things.reduce((sum, t) => sum + t.weight * overlap(x, y, t), away * 22);
        if (cost < least) [least, best] = [cost, { x, y }];
      };
      for (let away = 18; away < 150; away += 4) {
        for (const f of [0.5, 0.35, 0.65, 0.2, 0.8, 0.08, 0.92]) {
          if (across) offer(mx - w * f, my + away, away), offer(mx - w * f, my - away - h, away);
          else offer(mx + away, my - h * f, away), offer(mx - away - w, my - h * f, away);
        }
      }
      // from just past the message to the caption
      const { x, y } = best, gap = 11;
      const [l, t, sw, sh] = across ? (y > my ? [mx - 1, my + gap, 2, y - my - gap] : [mx - 1, y + h, 2, my - y - h - gap])
        : (x > mx ? [mx + gap, my - 1, x - mx - gap, 2] : [x + w, my - 1, mx - x - w - gap, 2]);
      Object.assign(stem.style, { left: `${l}px`, top: `${t}px`, width: `${sw}px`, height: `${sh}px` });
    }
    Object.assign(callout.style, { left: `${best.x}px`, top: `${best.y}px`, transformOrigin: `${mx - best.x}px ${my - best.y}px` });
  }

  // ---- the controls
  function setPlaying(on) {
    playing = on;
    held = false;
    play.innerHTML = icon(on ? "player-pause" : "player-play");
    play.title = play.ariaLabel = on ? "Pause" : "Play";
  }
  function seek(time) { // anywhere on the way, forwards or back
    const t = Math.min(LEGS.length - 0.001, Math.max(0, time)), i = Math.floor(t);
    if (i !== at) stale = true;
    [at, q, held] = [i, t - i, false];
  }
  function goTo(i) { // plays into the step, and stops there to be read
    [at, q, stale] = [i, 0, true];
    setPlaying(true);
    held = true;
    announce.textContent = `Step ${LEGS[i].step}. ${plain(LEGS[i])}`;
  }

  const flex = (n) => `style="flex: ${n}"`;
  track.innerHTML = CHAPTERS.map(([, i, n]) => `<span data-color="${LEGS[i].color}" ${flex(n)}><i></i></span>`).join("");
  chapters.innerHTML = CHAPTERS.map(([title, i, n]) => `<button type="button" tabindex="-1" data-leg="${i}" data-color="${LEGS[i].color}" ${flex(n)} aria-label="Step ${LEGS[i].step}: ${title}"><b>${LEGS[i].step}</b><span>${title}</span></button>`).join("");
  chapters.addEventListener("click", (e) => {
    const leg = e.target.closest("[data-leg]")?.dataset.leg;
    if (leg) goTo(Number(leg));
  });
  play.onclick = () => setPlaying(!playing);
  bar.setAttribute("aria-valuemin", 0);
  bar.setAttribute("aria-valuemax", LEGS.length);

  const pointed = (e) => {
    const r = bar.getBoundingClientRect();
    return (e.clientX - r.x) / r.width * LEGS.length;
  };
  const drop = () => {
    dragging = false;
    bar.classList.remove("held");
  };
  bar.addEventListener("pointerdown", (e) => {
    if (e.button) return;
    bar.setPointerCapture(e.pointerId);
    bar.classList.add("held");
    dragging = true;
    seek(pointed(e));
  });
  bar.addEventListener("pointermove", (e) => dragging && seek(pointed(e)));
  for (const type of ["pointerup", "pointercancel", "lostpointercapture"]) bar.addEventListener(type, drop);
  // sideways on a trackpad, or with Shift; up and down still scrolls the dialog
  let rest;
  player.addEventListener("wheel", (e) => {
    const by = e.shiftKey ? e.deltaY || e.deltaX : Math.abs(e.deltaX) > Math.abs(e.deltaY) ? e.deltaX : 0;
    if (!by) return;
    e.preventDefault();
    dragging = true;
    seek(at + q + by / bar.clientWidth * LEGS.length * 0.6);
    clearTimeout(rest);
    rest = setTimeout(drop, 250);
  }, { passive: false });
  bar.addEventListener("keydown", (e) => {
    const by = { ArrowRight: 0.1, ArrowUp: 0.1, ArrowLeft: -0.1, ArrowDown: -0.1 }[e.key];
    const leg = { PageDown: at + 1, PageUp: at - 1 }[e.key];
    if (by) {
      setPlaying(false);
      seek(at + q + by);
    } else if (leg !== undefined) goTo(Math.min(LEGS.length - 1, Math.max(0, leg)));
    else if (e.key === "Home") seek(0);
    else if (e.key === "End") seek(LEGS.length);
    else if (e.key === " ") setPlaying(!playing);
    else return;
    e.preventDefault();
  });

  setPlaying(true);
  play.hidden = calm.matches; // nothing plays by itself then; the steps can still be picked
  player.hidden = false;
  return { redrawn: () => { stale = true; } };
}
