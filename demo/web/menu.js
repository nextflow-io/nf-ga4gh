// The menu of examples, over the terminal: what each one does, to run or to see its code.
import { EXAMPLES } from "./examples.js";
import { nameOf, onMoved, shortPath, whereIs } from "./example-files.js";

const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });
const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;

// `run` runs a command, and `code` shows an example's code.
export function setUpMenu(menu, button, { run, code, folders }) {
  const open = (yes) => {
    menu.hidden = !yes;
    button.setAttribute("aria-expanded", String(yes));
    if (yes) menu.scrollTop = 0;
  };
  const start = (command) => {
    open(false);
    run(command);
  };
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
  for (const { file, about, group: name, run: main, then } of EXAMPLES) {
    if (name !== group) menu.append(make("h3", "", group = name));
    const item = make("div", "menu-item"), play = make("button", "menu-run"), title = make("b"), side = make("span", "menu-side");
    play.type = "button";
    play.innerHTML = icon("player-play");
    const words = make("span");
    words.append(title, make("small", "", about));
    play.append(words);
    play.onclick = () => start(main.command);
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
