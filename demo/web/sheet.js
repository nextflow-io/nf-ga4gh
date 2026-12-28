// On narrow screens a dialog is a sheet at the bottom (style.css), which can be
// dragged down to close it, as phones' own sheets can: by its grabber at any
// time, or by any part of it once it is scrolled to its top. Let go early and it
// goes back. The × and a tap outside still close it too.
const NARROW = "(max-width: 760px)"; // as in style.css

// The sheets that are on the move, and so show what is behind them
export const onTheMove = new Set();

export function setUpSheet(dialog) {
  const grabber = document.createElement("div");
  grabber.className = "grabber";
  grabber.setAttribute("aria-hidden", "true"); // the × is there for screen readers
  dialog.prepend(grabber);
  const narrow = matchMedia(NARROW), still = matchMedia("(prefers-reduced-motion: reduce)");
  let drag = null, moving = [], frame = 0;

  // Only the sheet's transform and the backdrop's opacity change, by animations
  // that the browser can run without laying out or styling what is in the sheet
  const animate = (from, to, options) => {
    const height = dialog.offsetHeight;
    const made = [dialog.animate({ transform: [`translateY(${from}px)`, `translateY(${to}px)`] }, options)];
    try {
      made.push(dialog.animate({ opacity: [1 - from / height, 1 - to / height] }, { ...options, pseudoElement: "::backdrop" }));
    } catch {} // the backdrop then stays as it is until the sheet is closed
    return made;
  };
  const stop = () => {
    for (const a of moving) a.cancel();
    moving = [];
    onTheMove.delete(dialog);
  };
  const draw = () => {
    frame = 0;
    for (const a of moving) a.currentTime = drag.y;
  };

  function begin(y, at) {
    // it may be caught on its way back
    const from = new DOMMatrix(getComputedStyle(dialog).transform).m42;
    stop();
    // held at 1 ms for each pixel, so that a drag only sets the time
    const height = dialog.offsetHeight;
    moving = animate(0, height, { duration: height, fill: "both" });
    for (const a of moving) a.pause();
    onTheMove.add(dialog);
    drag = { start: y - from, y: from, height, moves: [{ at, y: from }] };
    draw();
  }
  function move(y, at) {
    drag.y = Math.min(drag.height, Math.max(0, y - drag.start));
    drag.moves.push({ at, y: drag.y });
    frame ||= requestAnimationFrame(draw);
  }
  async function end(at, cancelled) {
    const { y, height, moves } = drag;
    // how fast it was going, in px a ms, over the last 100 ms
    const before = moves.findLast((m) => at - m.at > 100) ?? moves[0];
    const speed = (y - before.y) / Math.max(at - before.at, 16);
    const close = !cancelled && speed > -0.2 && (y > height / 3 || (speed > 0.4 && y > 20));
    cancelAnimationFrame(frame);
    frame = 0;
    drag = null;
    const to = close ? height : 0;
    const duration = still.matches ? 0 : close ? Math.min(250, Math.max(120, (height - y) / Math.max(speed, 1))) : 250;
    const old = moving;
    const now = moving = animate(y, to, { duration, easing: "cubic-bezier(.2, .8, .4, 1)", fill: "both" });
    for (const a of old) a.cancel();
    await Promise.allSettled(now.map((a) => a.finished));
    if (moving !== now) return; // caught again, or closed
    if (close) dialog.close();
    stop();
  }
  dialog.addEventListener("close", () => !drag && stop());

  // Touch: these are not passive, as a drag of the sheet must not scroll it too
  let touch = null;
  const scrolled = (el) => {
    for (; el && el !== dialog.parentElement; el = el.parentElement) if (el.scrollTop > 0) return true;
    return false;
  };
  dialog.addEventListener("touchstart", (e) => {
    if (e.touches.length > 1) {
      if (drag) end(e.timeStamp, true);
      touch = null;
      return;
    }
    const { clientX: x, clientY: y } = e.touches[0];
    const held = grabber.contains(e.target);
    const free = e.target !== dialog && !e.target.closest(".scrubber, input") && !scrolled(e.target);
    touch = narrow.matches && (held || free) ? { x, y, held } : null;
  }, { passive: true });
  dialog.addEventListener("touchmove", (e) => {
    if (!touch) return;
    const { clientX: x, clientY: y } = e.touches[0];
    if (!drag) {
      const [dx, dy] = [x - touch.x, y - touch.y];
      if (!dx && !dy) return;
      // anything but a pull down is for the browser: to scroll, or to select
      if (!touch.held && (dy <= Math.abs(dx) || !e.cancelable || !getSelection().isCollapsed)) return void (touch = null);
      begin(touch.y, e.timeStamp);
    }
    if (e.cancelable) e.preventDefault();
    move(y, e.timeStamp);
  }, { passive: false });
  for (const type of ["touchend", "touchcancel"]) {
    dialog.addEventListener(type, (e) => {
      touch = null;
      if (drag) end(e.timeStamp, type === "touchcancel");
    });
  }

  // A mouse, in a narrow window, has the grabber
  grabber.addEventListener("pointerdown", (e) => {
    if (e.pointerType === "touch" || e.button) return;
    grabber.setPointerCapture(e.pointerId);
    begin(e.clientY, e.timeStamp);
  });
  grabber.addEventListener("pointermove", (e) => {
    if (drag && grabber.hasPointerCapture(e.pointerId)) move(e.clientY, e.timeStamp);
  });
  for (const type of ["pointerup", "pointercancel"]) {
    grabber.addEventListener(type, (e) => {
      if (drag && grabber.hasPointerCapture(e.pointerId)) end(e.timeStamp, type === "pointercancel");
    });
  }
}
