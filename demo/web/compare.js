// ?compare: plays the loading animations over and over, with a menu to switch
// between them, and leaves the machine alone. For choosing one.
import { ANIMATIONS, DEFAULT, startLoading } from "./loading.js";

export function compare({ canvas, box, status, progress, ready }) {
  const bar = box.appendChild(Object.assign(document.createElement("div"), { id: "compare" }));
  bar.innerHTML = `<label>Animation <select>${Object.entries(ANIMATIONS).map(([id, { label }]) =>
    `<option value="${id}">${label}${id === DEFAULT ? " (now)" : ""}</option>`).join("")}</select></label>`;
  const menu = bar.querySelector("select");
  let playing, timer;
  const play = () => {
    playing?.stop();
    clearInterval(timer);
    playing = startLoading(canvas, menu.value);
    canvas.classList.remove("done");
    const start = performance.now();
    timer = setInterval(() => {
      const s = (performance.now() - start) / 1000, got = Math.min(51, Math.round(s * 8.5));
      const p = s < 6 ? 0.8 * s / 6 : s < 7 ? 0.8 + 0.1 * (s - 6) : 0.9;
      if (s > 12.5) return play();
      if (s > 9) {
        canvas.classList.add("done");
        return ready(9);
      }
      status(...(s < 0.4 ? ["Getting ready…"] : s < 6 ? ["Downloading the machine…", `${got} of 51 MiB`] : s < 7 ? ["Unpacking the machine…"] : ["Starting the machine…"]));
      progress(p);
      playing.progress(p);
    }, 60);
  };
  menu.onchange = play;
  play();
}
