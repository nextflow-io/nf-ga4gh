// The menu of examples, over the terminal: what each one does, to run or to see its code.
import { EXAMPLES, aboutTime } from "./examples.js";
import { nameOf, onMoved, shortPath, whereIs } from "./example-files.js";

// Dragging `handle` downwards moves `box` with the finger, and far enough lets `go` close it.
function pullsDown(box, handle, go) {
  let from = 0, at = 0, held = false;
  const move = (y) => {
    at = Math.max(0, y - from);
    box.style.transform = at ? `translateY(${at}px)` : "";
  };
  handle.addEventListener("pointerdown", (e) => {
    if (e.button || e.target.closest("button")) return; // the x in the corner is not a handle
    held = true;
    from = e.clientY;
    at = 0;
    box.style.transition = "none";
    handle.setPointerCapture(e.pointerId);
  });
  handle.addEventListener("pointermove", (e) => held && handle.hasPointerCapture(e.pointerId) && move(e.clientY));
  for (const type of ["pointerup", "pointercancel"]) handle.addEventListener(type, () => {
    if (!held) return;
    held = false;
    box.style.transition = "";
    const far = at > Math.min(90, box.offsetHeight / 3);
    box.style.transform = "";
    if (far && type === "pointerup") go();
  });
}

const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });
const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;

// `run` runs a command, `code` shows an example's code, `folders` opens and closes a
// folder from the visitor's computer, and `away` names the examples this browser cannot
// run, which is known only once the machine has started (main.js).
export function setUpMenu(menu, button, { run, code, folders, away = () => [] }) {
  const runners = new Map(); // file -> its play button, to turn off what cannot run
  const open = (yes) => {
    menu.hidden = !yes;
    button.setAttribute("aria-expanded", String(yes));
    if (yes) {
      const off = away();
      for (const [file, { play, note }] of runners) {
        play.disabled = off.includes(file);
        play.title = play.disabled ? `${file} reads a site that the page has to answer for, which this browser does not let it do for the machine` : "";
        note.hidden = !play.disabled;
      }
      menu.scrollTop = 0;
    }
  };
  const start = (command) => {
    open(false);
    run(command);
  };
  // A bar to take hold of, and an x: the menu can be pulled down out of the way, as
  // a sheet on a phone can, and closed from its own corner.
  const head = make("div", "menu-head");
  const grab = make("div", "grabber");
  grab.setAttribute("aria-hidden", "true"); // the x below is there for screen readers
  const shut = Object.assign(make("button", "icon-button menu-close"), {
    type: "button", title: "Close the examples", ariaLabel: "Close the examples", innerHTML: icon("x"),
  });
  shut.onclick = () => open(false);
  head.append(grab, shut);
  menu.append(head);
  pullsDown(menu, head, () => open(false));

  if (folders?.can) {
    menu.append(make("h3", "", "Your computer"));
    const item = make("div", "menu-item"), pick = make("button", "menu-run"), title = make("b"), about = make("small");
    pick.type = "button";
    const words = make("span");
    words.append(title, about);
    pick.append(words);
    pick.onclick = async () => {
      open(false);
      try {
        await (folders.at ? folders.close() : folders.open());
      } catch (err) {
        console.error(err);
      }
    };
    folders.watch(() => {
      pick.innerHTML = icon(folders.at ? "x" : "folder");
      pick.append(words);
      title.textContent = folders.at ? `Close ${folders.name}` : "Open a folder\u2026";
      about.textContent = folders.at ? "The machine stops reading and writing it." : "Run a workflow on your own files. They stay on your computer.";
      pick.title = folders.at ? `Unmount ${folders.at}` : "Pick a folder for the machine to read and write";
    });
    item.append(pick);
    menu.append(item);
  }
  let group;
  for (const { file, about, group: name, run: main, then, takes } of EXAMPLES) {
    if (name !== group) menu.append(make("h3", "", group = name));
    const item = make("div", "menu-item"), play = make("button", "menu-run"), title = make("b"), side = make("span", "menu-side");
    play.type = "button";
    play.innerHTML = icon("player-play");
    const words = make("span");
    words.append(title, make("small", "", about));
    if (takes !== undefined) words.append(make("small", "takes", `Runtime: ~${aboutTime(takes)}`));
    play.append(words);
    play.onclick = () => start(main.command);
    const note = make("small", "not-here", "Not in this browser \u2014 it runs in Chrome and Edge");
    note.hidden = true;
    words.append(note);
    runners.set(file, { play, note });
    if (then) {
      const again = Object.assign(make("button", "", then.label), { type: "button", title: `${then.about} Types ${then.command}` });
      again.onclick = () => start(then.command);
      side.append(again);
      onMoved(() => (again.disabled = !whereIs(file)));
    }
    const see = Object.assign(make("button", "icon-button"), { type: "button", title: "Show the code", innerHTML: icon("file-text") });
    see.onclick = () => {
      open(false);
      code(file);
    };
    side.append(see);
    onMoved(() => {
      const path = whereIs(file);
      play.disabled = !path;
      title.textContent = path ? shortPath(path) : `${file}, which was removed`;
      see.setAttribute("aria-label", `Show the code of ${nameOf(file)}`);
    });
    item.append(play, side);
    menu.append(item);
  }

  button.onclick = () => open(menu.hidden);
  for (const el of [menu, button]) el.addEventListener("keydown", (e) => {
    if (e.key !== "Escape" || menu.hidden) return;
    open(false);
    button.focus();
  });
  // a tap anywhere else, or another view, puts it away
  document.addEventListener("click", (e) => !menu.hidden && !menu.contains(e.target) && !button.contains(e.target) && open(false));
  document.addEventListener("viewchange", () => open(false));
}
