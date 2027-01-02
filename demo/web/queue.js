// The runner: a circle in the terminal's corner that says what the machine is doing.
// Its ring fills as the running command gets through its usual time, and opening it
// shows that command, the ones waiting their turn (the machine runs one at a time, so
// a command picked or typed while another runs waits instead of being forgotten) and
// the ones already run. Under each are the TES tasks it has sent, with their states: one
// opens in the server's dashboard. A button beside a command runs it again.
import { tes } from "./tes.js";
import { looks, word } from "./task-list.js";

const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;
const button = (name, title) => Object.assign(document.createElement("button"), {
  className: "icon-button", type: "button", title, ariaLabel: title, innerHTML: icon(name),
});
const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });
const SPIN = [..."\u280b\u2819\u2839\u2838\u283c\u2834\u2826\u2827\u2807\u280f"];
const ROUND = 2 * Math.PI * 17; // the ring's circumference, for r="17"
const phone = matchMedia("(max-width: 760px)"); // as in style.css
const MOST_DONE = 12; // commands kept in the history
const MOST_TASKS = 6; // of one command: the dashboard has the rest
const spent = (ms) => (ms < 60_000 ? `${Math.floor(ms / 1000)}s` : `${Math.floor(ms / 60_000)}m ${String(Math.floor((ms % 60_000) / 1000)).padStart(2, "0")}s`);

// `box` is where the circle goes (the terminal's box), `run` sends a command again, and
// `show` opens the task with an ID, or with none, the page of them all.
export function setUpQueue({ box, run = () => {}, show = () => {} }) {
  const waiting = [];
  const done = []; // most recent first
  const watchers = [];
  let at = null; // the running command: { line, from, takes, ms, over, tasks: their IDs }
  const tasks = new Map(); // by ID, as the server last had them

  const widget = make("div", "runner");
  const ring = Object.assign(make("button", "runner-ring"), { type: "button" });
  ring.setAttribute("aria-haspopup", "dialog");
  ring.setAttribute("aria-expanded", "false");
  ring.innerHTML = `<svg class="runner-dial" viewBox="0 0 40 40" aria-hidden="true">
      <circle class="runner-track" cx="20" cy="20" r="17"/>
      <circle class="runner-arc" cx="20" cy="20" r="17" stroke-dasharray="${ROUND}" stroke-dashoffset="${ROUND}"/>
    </svg><span class="runner-face" aria-hidden="true">${icon("list-check")}</span><span class="runner-count count" hidden></span>`;
  const face = ring.querySelector(".runner-face");
  const arc = ring.querySelector(".runner-arc");
  const count = ring.querySelector(".runner-count");

  const panel = make("div", "runner-panel");
  panel.setAttribute("role", "dialog");
  panel.setAttribute("aria-label", "What the machine is running");
  panel.hidden = true;
  const now = make("div", "runner-now");
  const nowLine = make("p", "command");
  const bar = make("div", "runner-bar");
  bar.append(make("i"));
  const nowTime = make("p", "hint");
  const nowTasks = make("ul", "runner-tasks");
  now.append(make("h3", "", "Running"), nowLine, bar, nowTime, nowTasks);
  const nothing = make("p", "hint");
  const NOTHING = {
    fresh: "<b>No tasks run yet.</b> Pick an example or type a command, and see the task progress here\u2026",
    again: "<b>Nothing is running.</b> Pick an example or type a command. Press a task below to open it.",
  };
  let said; // which of the two it says now
  const nextHead = make("h3", "", "Waiting");
  const list = document.createElement("ol");
  list.className = "queue-list";
  const clear = Object.assign(make("button", "runner-clear", "Clear commands"), { type: "button" });
  const doneHead = make("h3", "", "Done");
  const past = document.createElement("ol");
  past.className = "runner-done";
  panel.append(now, nothing, nextHead, list, clear, doneHead, past);
  widget.append(ring, panel);
  box.append(widget);

  function drawNow() {
    now.hidden = !at;
    nothing.hidden = Boolean(at);
    // with nothing above or below it, the line sits in the middle and says that
    // nothing has run at all, as the other views do; over a list of what has run,
    // it heads the panel and says only that none of it is running now
    const fresh = !waiting.length && !done.length;
    if (said !== fresh) {
      said = fresh;
      nothing.innerHTML = fresh ? NOTHING.fresh : NOTHING.again;
      nothing.classList.toggle("middle", fresh);
    }
    if (!at) return;
    const { line, ms, takes, over } = at;
    const says = line ?? "a command you typed";
    if (nowLine.textContent !== says) nowLine.textContent = says;
    const part = takes === undefined ? 0 : Math.min(1, ms / (takes * 1000));
    bar.hidden = takes === undefined;
    bar.firstChild.style.width = `${part * 100}%`;
    bar.classList.toggle("over", Boolean(over));
    nowTime.textContent = takes === undefined ? spent(ms)
      : over ? `${spent(ms)}, longer than usual` : `${spent(ms)} of about ${spent(takes * 1000)}`;
  }

  function drawWaiting() {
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
        drawWaiting();
        (list.querySelector("input") ?? ring).focus?.();
      };
      row.append(grip, text, out);
      return row;
    }));
    nextHead.hidden = waiting.length === 0;
    list.hidden = waiting.length === 0;
    clear.hidden = waiting.length === 0;
  }

  function drawTasks(list, ids) {
    const open2 = (id) => () => {
      if (phone.matches) open(false); // one view at a time there: elsewhere the task is beside it
      show(id);
    };
    const rows = ids.slice(0, MOST_TASKS).map((id) => {
      const { name, state } = tasks.get(id), li = make("li"), one = make("button");
      Object.assign(one, { type: "button", title: `Open ${name || "the task"} in ${tes.name}: ${id}`, onclick: open2(id) });
      const pill = make("span", "task-state", word(state));
      pill.dataset.looks = looks(state);
      one.append(make("b", "", name || "task"), make("code", "", id.slice(0, 8)), pill);
      li.append(one);
      return li;
    });
    if (ids.length > MOST_TASKS) {
      const li = make("li"), all = Object.assign(make("button", "", `All ${ids.length} tasks in ${tes.name}`), { type: "button", onclick: open2() });
      li.append(all);
      rows.push(li);
    }
    list.replaceChildren(...rows);
    list.hidden = !rows.length;
  }

  function drawDone() {
    doneHead.hidden = done.length === 0;
    past.hidden = done.length === 0;
    past.replaceChildren(...done.map(({ line, secs, tasks: ids }) => {
      const row = document.createElement("li"), head = make("div", "runner-line"), sent = make("ul", "runner-tasks");
      const what = make("div", "runner-sent");
      const took = secs === undefined ? "" : secs < 1 ? "under a second" : spent(secs * 1000);
      what.append(make("span", "command", line), make("small", "", took));
      const again = button("refresh", `Run “${line}” again`);
      again.onclick = () => {
        open(false);
        run(line);
      };
      head.append(what, again);
      drawTasks(sent, ids);
      row.append(head, sent);
      return row;
    }));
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
        const box2 = other.getBoundingClientRect();
        if (y < box2.top + box2.height / 2) return other;
      }
      return null;
    };
    const follow = (ev) => {
      const before = over(ev.clientY);
      if (before !== row.nextSibling) list.insertBefore(row, before);
    };
    const stop = () => {
      grip.removeEventListener("pointermove", follow);
      row.classList.remove("moving");
      const order = [...list.children].map((li) => waiting[Number(li.dataset.from)]);
      waiting.length = 0;
      waiting.push(...order);
      tell();
      drawWaiting();
    };
    grip.addEventListener("pointermove", follow);
    grip.addEventListener("pointerup", stop, { once: true });
    grip.addEventListener("pointercancel", stop, { once: true });
  }

  function move(from, to) {
    waiting.splice(to, 0, ...waiting.splice(from, 1));
    tell();
    drawWaiting();
  }

  // The circle itself: the ring's fill, the face and the count, without redrawing the
  // panel's rows (an input being typed into is in there).
  let frame = 0;
  function tell() {
    const part = at && at.takes !== undefined ? Math.min(1, at.ms / (at.takes * 1000)) : 0;
    arc.style.strokeDashoffset = String(ROUND * (1 - part));
    widget.classList.toggle("going", Boolean(at));
    widget.classList.toggle("over", Boolean(at?.over));
    face.innerHTML = at ? SPIN[frame % SPIN.length] : icon("list-check");
    count.textContent = String(waiting.length);
    count.hidden = waiting.length === 0;
    ring.title = at
      ? `${at.line ?? "Running"} — ${spent(at.ms)}${waiting.length ? `, ${waiting.length} waiting` : ""}`
      : waiting.length ? `${waiting.length} waiting their turn` : "What the machine has run";
    ring.setAttribute("aria-label", ring.title);
    for (const watch of watchers) watch(waiting.length);
  }

  const open = (on) => {
    panel.hidden = !on;
    ring.setAttribute("aria-expanded", String(Boolean(on)));
    if (on) {
      drawDone();
      drawTasks(nowTasks, at?.tasks ?? []);
    }
  };
  ring.onclick = () => open(panel.hidden);
  clear.onclick = () => {
    waiting.length = 0;
    tell();
    drawWaiting();
    ring.focus();
  };
  document.addEventListener("click", (e) => {
    if (!panel.hidden && e.isTrusted && e.target.isConnected && !widget.contains(e.target)) open(false);
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && !panel.hidden) {
      open(false);
      ring.focus();
    }
  });

  drawNow();
  drawWaiting();
  drawDone();
  tell();

  return {
    add(line) {
      waiting.push(line);
      tell();
      drawWaiting();
      return waiting.length;
    },
    take() {
      const line = waiting.shift() ?? null;
      if (line !== null) {
        tell();
        drawWaiting();
      }
      return line;
    },
    // Takes a line out, if it is waiting. Returns whether it was.
    drop(line) {
      const i = waiting.indexOf(line);
      if (i < 0) return false;
      waiting.splice(i, 1);
      tell();
      drawWaiting();
      return true;
    },
    get size() { return waiting.length; },
    // A command is running, for `takes` seconds if its usual time is known
    started(line, takes) {
      at = { line, takes, ms: 0, over: false, tasks: [] };
      drawTasks(nowTasks, []);
      frame = 0;
      tell();
      drawNow();
    },
    // How long it has been going, every frame of the spinner
    tick(ms) {
      if (!at) return;
      at.ms = ms;
      at.over = at.takes !== undefined && ms > at.takes * 1000;
      frame++;
      tell();
      if (!panel.hidden) drawNow();
    },
    // It is over: into the history, most recent first. A line that sent no tasks is there
    // once; one that did is there for each time, as its tasks are others.
    ended(line, secs) {
      const sent = at?.tasks ?? [];
      at = null;
      if (line) {
        const i = done.findIndex((d) => d.line === line && !d.tasks.length);
        if (i >= 0) done.splice(i, 1);
        done.unshift({ line, secs, tasks: sent });
        done.splice(MOST_DONE);
      }
      tell();
      drawNow();
      if (!panel.hidden) drawDone();
    },
    // What the server has now. A task that it didn't have before is of the command that is
    // running, or else of the last one.
    tasks(list) {
      let changed = false;
      for (const task of [...list].sort((a, b) => Date.parse(a.creation_time ?? "") - Date.parse(b.creation_time ?? "") || 0)) {
        const before = tasks.get(task.id);
        if (!before) (at ?? done[0])?.tasks.push(task.id);
        changed ||= before?.state !== task.state;
        tasks.set(task.id, { name: task.name, state: task.state });
      }
      if (!changed || panel.hidden) return;
      drawDone();
      drawTasks(nowTasks, at?.tasks ?? []);
    },
    open,
    // told how many are waiting, now and whenever that changes
    watch(fn) {
      watchers.push(fn);
      fn(waiting.length);
    },
  };
}
