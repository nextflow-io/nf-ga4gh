// The examples of examples.js as they are in the machine: where each file is now, and
// what it says. The Examples tab, the menu of examples, the Diagram and TES tasks
// tabs and the guide's links all ask here, so a file that is moved, renamed, removed or
// changed, in the terminal or on the page, is so everywhere.
import { EXAMPLES, HOME, putExamples } from "./examples.js";
import { text as fileText } from "./files.js";

const quote = (path) => (/^[\w@%+=:,./-]+$/.test(path) ? path : `'${path.replaceAll("'", "'\\''")}'`);
const base = (path) => path.split("/").pop();
const files = new Map(EXAMPLES.map(({ file }) => [file, { file, path: `${HOME}/${file}`, id: "", text: undefined }]));
const first = new Map(EXAMPLES.map(({ file }) => [file, fileText(`examples/${file}`)])); // the page's
for (const code of first.values()) code.catch(() => {}); // the Examples tab says so
const changed = new Set();
const tell = () => { for (const f of changed) f(); };

export const firstText = (file) => first.get(file);
// Calls `f` now, and when a file has been moved, removed or put back.
export function onMoved(f) {
  changed.add(f);
  f();
}
// Where a file is, or null if it has been removed; and for people, ~/hello.nf
export const whereIs = (file) => files.get(file).path;
export const shortPath = (path) => (path.startsWith(`${HOME}/`) ? path.replace(HOME, "~") : path);
export const nameOf = (file) => base(whereIs(file) ?? file);

// The command as the terminal must have it: with the file's path, if it isn't in the
// folder that the shell is in. `gone` is a file that it needs and that has been removed.
const NAMES = new RegExp(`(^| )(${EXAMPLES.map(({ file }) => file.replaceAll(".", "\\.")).join("|")})(?= |$)`);
export function resolve(command, folder = HOME) {
  let gone = null;
  const line = command.replace(NAMES, (all, space, file) => {
    const path = whereIs(file);
    if (!path) gone = file;
    if (!path || path === `${folder}/${file}`) return all;
    return space + (path.startsWith(`${HOME}/`) ? `~/${quote(path.slice(HOME.length + 1))}` : quote(path));
  });
  return { line, gone };
}

// main.js wires this up, as it owns the Examples tab: it opens the tab at a file.
// The buttons are made before that happens, so they wait, hidden, until it does.
let seeCode = null;
const seers = [];
export const onSee = (fn) => {
  seeCode = fn;
  for (const el of seers) el.hidden = false;
};

// The examples that this browser can't run have no such button (main.js says which, once it
// knows). The Examples menu and tab still have them, greyed out.
let off = [];
const pairs = [];
export const turnOff = (files) => {
  off = files;
  for (const [file, pair] of pairs) pair.hidden = off.includes(file);
};

// A row of buttons, one for each example: its name runs it, and the page beside
// the name opens its code. `run` is given the example.
export function pills(box, list, run) {
  for (const example of list) {
    const { file, about } = example;
    const pill = document.createElement("button");
    pill.type = "button";
    pill.className = "pill";
    pill.innerHTML = `<svg class="icon" aria-hidden="true"><use href="icons.svg#player-play"/></svg><span></span>`;
    pill.onclick = () => run(example);
    const see = document.createElement("button");
    see.type = "button";
    see.className = "pill-see";
    see.hidden = !seeCode;
    see.innerHTML = `<svg class="icon" aria-hidden="true"><use href="icons.svg#file-text"/></svg>`;
    see.onclick = () => seeCode?.(file);
    seers.push(see);
    onMoved(() => {
      const path = whereIs(file);
      pill.lastChild.textContent = nameOf(file);
      pill.disabled = !path;
      pill.title = path ? `${about} ${shortPath(path)}` : `${file} has been removed. The Examples tab can put it back.`;
      see.title = see.ariaLabel = `Show the code of ${nameOf(file)}`;
    });
    const pair = document.createElement("span");
    pair.className = "pill-pair";
    pair.append(pill, see);
    pair.hidden = off.includes(file);
    pairs.push([file, pair]);
    box.append(pair);
  }
}

// In the machine: `exec` runs a command there, out of sight
let exec = null, work = Promise.resolve();
const inTurn = (f) => (work = work.catch(() => {}).then(f));
export const connect = (run) => (exec = run);
export const connected = () => exec !== null;
export async function put(run) {
  const texts = await Promise.all([...first].map(async ([file, code]) => [file, await code.catch(() => null)]));
  await putExamples(run, texts.filter(([, text]) => text !== null));
}

const sh = async (script, args = [], options) => {
  const { stdout, stderr, exitCode } = await exec("sh", ["-c", script, "sh", ...args], options);
  if (exitCode) throw new Error(stderr || `exit ${exitCode}`);
  return stdout;
};
// each file's name, its ID, which moving it keeps, and its text
const READ = `while [ $# -gt 0 ]; do [ -f "$2" ] && printf '\\001%s\\n%s\\n' "$1" "$(stat -c '%i %Y' "$2")" && cat "$2"; shift 2; done; true`;
const FIND = `find ${HOME} /tmp \\( -name work -o -name '.nextflow*' -o -name 'nfwarm*' -o -name funnel-work-dir \\) -prune -o -type f -exec stat -c '%i %Y %n' {} + 2>/dev/null; true`;

// Reads them all again. Returns [file, text] of each that is there.
export const look = () => inTurn(async () => {
  const read = async (places) => {
    if (!places.length) return [];
    const out = await sh(READ, places.flat());
    return out.split("\x01").slice(1).map((part) => {
      const [, file, id] = /^(.*)\n(.*)\n/.exec(part);
      return { file, id, text: part.slice(file.length + id.length + 2) };
    });
  };
  const before = JSON.stringify([...files.values()].map((f) => f.path));
  const places = new Map([...files.values()].map((f) => [f.file, f.path ?? `${HOME}/${f.file}`]));
  const found = await read([...places]);
  const lost = [...files.values()].filter((f) => !found.some((g) => g.file === f.file));
  if (lost.length) {
    // moved, and maybe renamed; or one of the same name somewhere else
    const taken = new Set(found.map((g) => places.get(g.file)));
    const all = (await sh(FIND)).split("\n").map((line) => /^(\d+ \d+) (.*)$/.exec(line)).filter(Boolean)
      .map(([, id, path]) => ({ id, path })).filter(({ path }) => !taken.has(path));
    const moved = [];
    for (const f of lost) {
      const at = all.find(({ id }) => id === f.id) ?? all.find(({ path }) => base(path) === f.file);
      if (at) moved.push([f.file, at.path]), places.set(f.file, at.path);
      else f.path = null;
    }
    found.push(...await read(moved));
  }
  for (const { file, id, text } of found) Object.assign(files.get(file), { path: places.get(file), id, text });
  if (JSON.stringify([...files.values()].map((f) => f.path)) !== before) tell();
  return found.map(({ file, text }) => [file, text]);
});

// Writes one, where it is, or back in the home folder if it had been removed. It is a new
// file, as sh reads a script while it runs it.
export const write = (file, text) => inTurn(async () => {
  const f = files.get(file), path = f.path ?? `${HOME}/${file}`;
  f.id = (await sh(`cat > "$1.new" && mv "$1.new" "$1" && stat -c '%i %Y' "$1"`, [path], { input: text })).trim();
  f.text = text;
  if (f.path === path) return;
  f.path = path;
  tell();
});
