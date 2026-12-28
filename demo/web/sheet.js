// On narrow screens a dialog is a sheet at the bottom (style.css). This gives it a
// grabber, as phones' own sheets have: drag it down to close the sheet, or let go
// early and it goes back. The × and a tap outside still close it too.
export function setUpSheet(dialog) {
  const grabber = document.createElement("div");
  grabber.className = "grabber";
  grabber.setAttribute("aria-hidden", "true"); // the × is there for screen readers
  dialog.prepend(grabber);
  const still = matchMedia("(prefers-reduced-motion: reduce)");
  let drag = null;

  // both the sheet and what is behind it: the backdrop clears as the sheet leaves
  const place = (y) => {
    dialog.style.transform = y ? `translateY(${y}px)` : "";
    dialog.style.setProperty("--gone", y ? y / dialog.offsetHeight : 0);
  };
  const slide = async (from, to) => {
    if (still.matches) return;
    await dialog.animate([{ transform: `translateY(${from}px)` }, { transform: `translateY(${to}px)` }],
      { duration: 200, easing: "ease-out" }).finished.catch(() => {});
  };

  grabber.addEventListener("pointerdown", (e) => {
    if (drag || !e.isPrimary || e.button) return;
    drag = { id: e.pointerId, start: e.clientY, y: 0, moves: [{ at: e.timeStamp, y: 0 }] };
    grabber.setPointerCapture(e.pointerId);
  });
  grabber.addEventListener("pointermove", (e) => {
    if (e.pointerId !== drag?.id) return;
    drag.y = Math.max(0, e.clientY - drag.start);
    drag.moves.push({ at: e.timeStamp, y: drag.y });
    place(drag.y);
  });
  const end = async (e) => {
    if (e.pointerId !== drag?.id) return;
    const { y, moves } = drag;
    const height = dialog.offsetHeight;
    // a flick: how far it went in the last 100 ms
    const before = moves.findLast((m) => e.timeStamp - m.at > 100) ?? moves[0];
    const flicked = y - before.y > 30;
    const close = e.type === "pointerup" && (flicked || y > height / 4);
    drag = null;
    if (close) {
      dialog.style.setProperty("--gone", 1);
      await slide(y, height);
      dialog.close();
    }
    place(0);
    if (!close && y) await slide(y, 0);
  };
  grabber.addEventListener("pointerup", end);
  grabber.addEventListener("pointercancel", end);
}
