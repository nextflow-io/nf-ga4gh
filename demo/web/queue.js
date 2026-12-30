// The commands waiting their turn. The machine runs one at a time, so a command
// picked or typed while another is running waits here instead of being forgotten,
// and the pop-out next to it shows what is waiting: each one can be changed, moved
// or taken out before it runs.
const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;
const button = (name, title) => Object.assign(document.createElement("button"), {
  className: "icon-button", type: "button", title, ariaLabel: title, innerHTML: icon(name),
});

// `count` is the badge on the button that opens `dialog`.
export function setUpQueue(dialog, opener, count) {
  const waiting = [];
  const list = dialog.querySelector("#queue-list");
  const empty = dialog.querySelector("#queue-empty");
  const clear = dialog.querySelector("#queue-clear");

  function draw() {
    list.replaceChildren(...waiting.map((line, i) => {
      const row = document.createElement("li");
      const text = Object.assign(document.createElement("input"), { value: line, ariaLabel: `Command ${i + 1} of ${waiting.length}` });
      text.oninput = () => (waiting[i] = text.value);
      text.onkeydown = (e) => { if (e.key === "Enter") text.blur(); };
      const up = button("arrow-up", "Move up"), down = button("arrow-down", "Move down"), out = button("x", "Take it out");
      up.disabled = i === 0;
      down.disabled = i === waiting.length - 1;
      up.onclick = () => move(i, i - 1);
      down.onclick = () => move(i, i + 1);
      out.onclick = () => {
        waiting.splice(i, 1);
        tell();
        (list.querySelector("input") ?? clear ?? opener).focus?.();
      };
      row.append(text, up, down, out);
      return row;
    }));
    empty.hidden = waiting.length > 0;
    clear.hidden = waiting.length === 0;
  }
  function move(from, to) {
    waiting.splice(to, 0, ...waiting.splice(from, 1));
    tell();
    list.children[to]?.querySelector("input")?.focus();
  }
  function tell() {
    count.textContent = String(waiting.length);
    count.hidden = waiting.length === 0;
    opener.title = waiting.length
      ? `${waiting.length} command${waiting.length > 1 ? "s" : ""} waiting their turn`
      : "Commands waiting their turn";
    if (dialog.open) draw();
  }

  clear.onclick = () => {
    waiting.length = 0;
    tell();
    draw();
    opener.focus();
  };
  dialog.addEventListener("click", (e) => e.target === dialog && dialog.close());

  return {
    add(line) {
      waiting.push(line);
      tell();
      return waiting.length;
    },
    take() {
      const line = waiting.shift() ?? null;
      if (line !== null) tell();
      return line;
    },
    get size() { return waiting.length; },
    show() {
      draw();
      dialog.showModal();
    },
  };
}
