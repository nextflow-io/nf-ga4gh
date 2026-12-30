// The commands waiting their turn. The machine runs one at a time, so a command
// picked or typed while another is running waits here instead of being forgotten.
// This builds the Queue tab of the examples panel (menu.js): each command can be
// changed, dragged into another place or taken out before it runs.
const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;
const button = (name, title) => Object.assign(document.createElement("button"), {
  className: "icon-button", type: "button", title, ariaLabel: title, innerHTML: icon(name),
});
const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });

// `badge` is the count on `opener`, the button that opens the panel.
export function setUpQueue({ badge, opener }) {
  const waiting = [];
  const watchers = [];
  const panel = make("div", "queue");
  const empty = make("p", "hint", "Nothing is waiting. A command picked while another one runs waits here, and can be changed or moved before its turn.");
  const list = document.createElement("ol");
  const clear = Object.assign(make("button", "", "Clear commands"), { type: "button", disabled: true });
  panel.append(empty, list, clear);

  function draw() {
    list.replaceChildren(...waiting.map((line, i) => {
      const row = document.createElement("li");
      row.dataset.from = String(i);
      const grip = button("grip-vertical", "Drag to move it, or hold it and use the arrow keys");
      grip.classList.add("grip");
      grip.addEventListener("pointerdown", (e) => hold(e, row));
      grip.onkeydown = (e) => {
        const to = e.key === "ArrowUp" ? i - 1 : e.key === "ArrowDown" ? i + 1 : null;
        if (to === null || to < 0 || to >= waiting.length) return;
        e.preventDefault();
        move(i, to);
        list.children[to]?.querySelector(".grip")?.focus();
      };
      const text = Object.assign(document.createElement("input"), { value: line, ariaLabel: `Command ${i + 1} of ${waiting.length}` });
      text.oninput = () => (waiting[i] = text.value);
      text.onkeydown = (e) => { if (e.key === "Enter") text.blur(); };
      const out = button("x", "Take it out");
      out.onclick = () => {
        waiting.splice(i, 1);
        tell();
        draw();
        (list.querySelector("input") ?? clear).focus?.();
      };
      row.append(grip, text, out);
      return row;
    }));
    empty.hidden = waiting.length > 0;
    clear.disabled = waiting.length === 0;
  }

  // Dragging a row: it moves in the list as the pointer passes the others, and where it
  // is let go is where it waits. The list is left alone until then, so nothing is rebuilt
  // under the finger.
  function hold(e, row) {
    if (e.button) return;
    e.preventDefault();
    const grip = e.currentTarget;
    grip.setPointerCapture(e.pointerId);
    row.classList.add("moving");
    const over = (y) => {
      for (const other of list.children) {
        if (other === row) continue;
        const box = other.getBoundingClientRect();
        if (y < box.top + box.height / 2) return other;
      }
      return null;
    };
    const follow = (ev) => {
      const before = over(ev.clientY);
      if (before !== row.nextSibling) list.insertBefore(row, before);
    };
    const done = () => {
      grip.removeEventListener("pointermove", follow);
      row.classList.remove("moving");
      const order = [...list.children].map((li) => waiting[Number(li.dataset.from)]);
      waiting.length = 0;
      waiting.push(...order);
      tell();
      draw();
    };
    grip.addEventListener("pointermove", follow);
    grip.addEventListener("pointerup", done, { once: true });
    grip.addEventListener("pointercancel", done, { once: true });
  }

  function move(from, to) {
    waiting.splice(to, 0, ...waiting.splice(from, 1));
    tell();
    draw();
  }
  function tell() {
    badge.textContent = String(waiting.length);
    badge.hidden = waiting.length === 0;
    opener.title = waiting.length
      ? `Examples, commands, and ${waiting.length} waiting their turn`
      : "Examples, commands and the queue";
    for (const watch of watchers) watch(waiting.length);
  }

  clear.onclick = () => {
    waiting.length = 0;
    tell();
    draw();
    opener.focus();
  };
  draw();

  return {
    panel,
    add(line) {
      waiting.push(line);
      tell();
      draw();
      return waiting.length;
    },
    take() {
      const line = waiting.shift() ?? null;
      if (line !== null) {
        tell();
        draw();
      }
      return line;
    },
    get size() { return waiting.length; },
    // told how many are waiting, now and whenever that changes
    watch(fn) {
      watchers.push(fn);
      fn(waiting.length);
    },
  };
}
