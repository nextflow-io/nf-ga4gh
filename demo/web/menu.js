// One panel over the terminal, in three tabs: the workflows to run, a few commands
// worth typing. What is running and waiting is the runner's, in the terminal's corner.
import { EXAMPLES, aboutTime } from "./examples.js";
import { nameOf, onMoved, shortPath, whereIs } from "./example-files.js";
import { whereFolderWorks, whyNoFolder } from "./folder.js";
import { filesEntry } from "./picked.js";

// Dragging `handle` downwards moves `box` with the finger, and far enough lets `go` close it.
// Only where the panel is a sheet: a window with a pointer has the x, and no grabber
const asSheet = matchMedia("(max-width: 760px)");

function pullsDown(box, handle, go) {
  let from = 0, at = 0, held = false;
  const move = (y) => {
    at = Math.max(0, y - from);
    box.style.transform = at ? `translateY(${at}px)` : "";
  };
  handle.addEventListener("pointerdown", (e) => {
    if (e.button || !asSheet.matches || e.target.closest("button")) return; // the x in the corner is not a handle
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
export function setUpMenu(menu, button, { run, code, codeGroup = () => {}, folders, picks, away = () => [], why = () => ({ words: "" }), commands = () => [], say = () => {} }) {
  const runners = new Map(); // file -> its play button, to turn off what cannot run
  const open = (yes, tab) => {
    menu.hidden = !yes;
    button.setAttribute("aria-expanded", String(yes));
    if (!yes) return;
    const off = away();
    for (const [file, { play, note, reason }] of runners) {
      play.disabled = off.includes(file);
      play.title = play.disabled ? `${file} is not supported by this browser` : "";
      if (play.disabled) {
        const { words, sources = [] } = why(file);
        reason.replaceChildren(` ${words} `);
        for (const [label, href] of sources) {
          const link = Object.assign(document.createElement("a"), { href, textContent: label, target: "_blank", rel: "noreferrer" });
          if (reason.querySelector("a")) reason.append(document.createTextNode(", "));
          else reason.append(document.createTextNode("Sources: "));
          reason.append(link);
        }
      }
      note.hidden = !play.disabled;
    }
    if (tab) show(tab);
    menu.scrollTop = 0;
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
  const top = make("div", "menu-top"); // the head and the tabs stay as the rest scrolls
  top.append(head);
  menu.append(top);
  pullsDown(menu, head, () => open(false));

  // Two tabs, and a panel under each
  const strip = make("div", "menu-tabs");
  strip.setAttribute("role", "tablist");
  strip.setAttribute("aria-label", "Examples and commands");
  const panels = new Map();
  const tabs = new Map();
  const show = (name) => {
    for (const [other, tab] of tabs) {
      const on = other === name;
      tab.setAttribute("aria-selected", String(on));
      tab.tabIndex = on ? 0 : -1;
      panels.get(other).hidden = !on;
    }
    menu.scrollTop = 0;
  };
  const addTab = (name, label) => {
    const tab = Object.assign(make("button", "pane-tab menu-tab"), { type: "button", id: `menu-tab-${name}`, textContent: label });
    tab.setAttribute("role", "tab");
    tab.setAttribute("aria-controls", `menu-panel-${name}`);
    tab.onclick = () => show(name);
    tab.onkeydown = (e) => {
      const names = [...tabs.keys()], at = names.indexOf(name);
      const to = e.key === "ArrowRight" ? at + 1 : e.key === "ArrowLeft" ? at - 1 : null;
      if (to === null) return;
      e.preventDefault();
      const next = names[(to + names.length) % names.length];
      show(next);
      tabs.get(next).focus();
    };
    const panel = make("div", "menu-panel");
    panel.id = `menu-panel-${name}`;
    panel.setAttribute("role", "tabpanel");
    panel.setAttribute("aria-labelledby", tab.id);
    strip.append(tab);
    menu.append(panel);
    tabs.set(name, tab);
    panels.set(name, panel);
    return panel;
  };
  top.append(strip);
  const workflows = addTab("workflows", "Workflows");
  const shell = addTab("commands", "Commands");

  if (folders) {
    workflows.append(make("h3", "", "Your computer"));
    const item = make("div", "menu-item"), pick = make("button", "menu-run"), title = make("b"), about = make("small");
    pick.type = "button";
    pick.disabled = !folders.can;
    let note = null;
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
    if (!folders.can) {
      // the entry is here all the same, so that it is plain what this browser is missing
      pick.innerHTML = icon("folder");
      pick.append(words);
      title.textContent = "Open a folder\u2026";
      about.textContent = whyNoFolder();
      pick.title = "Chrome or Edge on a computer, or Chrome on Android, can open a folder";
      item.append(pick);
      note = make("p", "menu-note"); // under the entry, not beside it
      note.innerHTML = whereFolderWorks;
    } else folders.watch(() => {
      pick.innerHTML = icon(folders.at ? "x" : "folder");
      pick.append(words);
      title.textContent = folders.at ? `Close ${folders.name}` : "Open a folder\u2026";
      about.textContent = folders.at ? "The machine stops reading and writing it." : "Run a workflow on your own files. They stay on your computer.";
      pick.title = folders.at ? `Unmount ${folders.at}` : "Pick a folder for the machine to read and write";
      item.append(pick);
    });
    workflows.append(item);
    if (note) workflows.append(note);
    // and files, which every browser can hand over, folder or no folder
    if (picks) {
      const theirs = filesEntry(picks, { mark: icon });
      theirs.classList.add("menu-item");
      theirs.querySelector(".file-open").classList.add("menu-run");
      theirs.querySelector(".file-open").addEventListener("click", () => open(false));
      workflows.append(theirs);
    }
  }
  // The first group is what the panel is for, so it needs no heading of its own —
  // unless the folder block is above it, whose heading its examples would fall under.
  let group = folders ? undefined : EXAMPLES[0]?.group;
  for (const { file, about, group: name, run: main, then, takes } of EXAMPLES) {
    if (name !== group) {
      // the heading, and a way to read every workflow under it
      const head = make("div", "menu-group");
      const all = Object.assign(make("button", "see-code"), { type: "button", title: `Show the code of ${name}` });
      all.innerHTML = `${icon("file-text")}<span>View all</span>`;
      all.onclick = () => {
        open(false);
        codeGroup(name); // this heading's group, not whichever the loop ended on
      };
      head.append(make("h3", "", group = name), all);
      workflows.append(head);
    }
    const item = make("div", "menu-item"), play = make("button", "menu-run"), title = make("b"), side = make("span", "menu-side");
    play.type = "button";
    play.innerHTML = icon("player-play");
    const words = make("span");
    words.append(title, make("small", "what", about));
    if (takes !== undefined) words.append(make("small", "takes", `Runtime: ~${aboutTime(takes)}`));
    play.append(words);
    play.onclick = () => start(main.command);
    const note = make("small", "not-here");
    const reason = make("span", "why");
    note.append(make("b", "", "Not supported by this browser."), reason);
    note.hidden = true;
    words.append(note);
    runners.set(file, { play, note, reason });
    if (then) {
      const again = Object.assign(make("button", "", then.label), { type: "button", title: `${then.about} Types ${then.command}` });
      again.onclick = () => start(then.command);
      side.append(again);
      onMoved(() => (again.disabled = !whereIs(file)));
    }
    const see = Object.assign(make("button", "see-code"), { type: "button", title: "Show the code" });
    see.innerHTML = `${icon("file-text")}<span>View</span>`;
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
    workflows.append(item);
  }

  // The commands tab: a line each, as the workflows are, with what it asks for
  for (const { title, about, command, icon: mark } of commands()) {
    const item = make("div", "menu-item"), go = make("button", "menu-run");
    go.type = "button";
    go.innerHTML = icon(mark ?? "terminal-2");
    const words = make("span");
    words.append(make("b", "", title), make("small", "what", about), make("small", "command", command));
    go.append(words);
    go.title = `Types ${command}`;
    go.onclick = () => start(command);
    const copy = Object.assign(make("button", "icon-button"), {
      type: "button", title: `Copy ${command}`, ariaLabel: `Copy the command for ${title}`, innerHTML: icon("copy"),
    });
    copy.onclick = async () => {
      try {
        await navigator.clipboard.writeText(command);
        say(`Copied: ${command}`);
      } catch {
        say("This browser would not let the page copy it.");
      }
    };
    const side = make("span", "menu-side");
    side.append(copy);
    item.append(go, side);
    item.classList.add("runs"); // anywhere but the copy button runs it
    item.onclick = (e) => !e.target.closest("button") && start(command);
    shell.append(item);
  }

  show("workflows");

  button.onclick = () => open(menu.hidden);
  menu.openAt = (tab) => open(true, tab);
  for (const el of [menu, button]) el.addEventListener("keydown", (e) => {
    if (e.key !== "Escape" || menu.hidden) return;
    open(false);
    button.focus();
  });
  // a tap anywhere else, or another view, puts it away
  // A row the panel itself took out is gone from the page by the time this runs, so it
  // is not in the panel any more: that is not a click outside it.
  document.addEventListener("click", (e) =>
    !menu.hidden && e.target.isConnected && !menu.contains(e.target) && !button.contains(e.target) && open(false));
  document.addEventListener("viewchange", () => open(false));
}
