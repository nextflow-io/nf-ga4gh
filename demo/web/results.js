// The files that the visitor's runs have made, to download: a reload starts the machine
// afresh, and they are gone with it. A result is a file in the home folder that was not
// there at the start, but for what is hidden, the work folders, and the files they
// uploaded, which are on a file system of their own (-xdev).
//
// Each says which task made it. Nothing records where a workflow published a file from, so
// it is looked for: a task's output of the same name, with the same bytes, that was there
// before the file was. One with no such task says nothing.
import { HOME } from "./examples.js";
import { saySize } from "./picked.js";
import { save } from "./live.js";
import { tes } from "./tes.js";

const ROWS = 8; // that a list shows: the zip has them all
const MOST = 2 ** 29; // bytes at once: more than the machine has room to make
// Links are followed: Nextflow publishes them unless it is told to copy
const FIND = `find ${HOME} -xdev \\( -name work -o -name '.*' \\) -prune -o \\( -type f -o -type l \\) -exec stat -L -c '%i %Y %s %F|%n' {} + 2> /dev/null; true`;
const ZIP = `import io, sys, zipfile
out = io.BytesIO()
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED, strict_timestamps=False) as z:
    for name in sys.argv[1:]: z.write(name)
sys.stdout.buffer.write(out.getvalue())`;

const SAME = 'while [ $# -gt 0 ]; do cmp -s "$2" "$3" && echo "$1"; shift 3; done; true'; // which pairs are
const TRIES = 3; // tasks to compare a file with: a workflow run again makes the same ones again
const INPUTS = 3; // that it names
const base = (path) => path.split("/").pop();
const local = (url = "") => url.replace(/^file:\/\//, "");

const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });
const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;

// `say` shows a line of text, and `open` a task, by its ID and where its link was. `look`
// and the downloads need the machine: `connect` has it, and a way to ask for its tasks.
export function setUpResults(say, open) {
  const watchers = new Set();
  const makers = new Map(); // by path: { id, size, task }, the task that made it, or null
  let exec = null, tasks = null, atStart = null, files = [], ready = null; // ready: a file that waits for another tap

  const bytes = async (command, args) => {
    const { stdout, stderr, exitCode } = await exec(command, args, { encoding: "buffer", maxBuffer: MOST, cwd: HOME });
    if (exitCode !== 0) throw new Error(new TextDecoder().decode(stderr) || `exit ${exitCode}`);
    return stdout;
  };
  // Saves what `get` makes as `name`. A phone opens its share sheet only right after a tap,
  // so a file that took too long is kept for the next one.
  const give = async (button, key, name, get) => {
    button.disabled = true;
    try {
      const file = ready?.key === key ? ready.file : new File([await get()], name);
      ready = null;
      if (await save(file)) return;
      ready = { key, file };
      say(`${name} is ready. Press the button again to save it.`);
    } catch (err) {
      console.error(err);
      say(`${name} could not be downloaded. Try again when nothing is running.`);
    } finally {
      button.disabled = false;
    }
  };
  // `path` is under the home folder
  const one = (path) => {
    const name = path.split("/").pop(), button = Object.assign(make("button", "icon-button get"), { type: "button", title: `Download ${name}`, innerHTML: icon("download") });
    button.setAttribute("aria-label", button.title);
    button.onclick = () => give(button, null, name, () => bytes("cat", ["--", path]));
    return button;
  };

  // Finds the tasks that made the files that are new or have changed
  const findMakers = async (now) => {
    for (const path of makers.keys()) if (!now.some((f) => f.path === path)) makers.delete(path);
    const fresh = now.filter(({ id, size, path }) => makers.get(path)?.id !== id || makers.get(path).size !== size);
    if (!fresh.length) return;
    const outputs = (await tasks()).flatMap((task) => {
      const log = task.logs?.at(-1), ended = Date.parse(log?.end_time ?? "");
      return (log?.outputs ?? []).map((f) => ({ task, ended, at: local(f.url), name: base(local(f.url)), size: Number(f.size_bytes) }));
    }).sort((a, b) => b.ended - a.ended);
    const pairs = fresh.flatMap((file, i) => {
      const until = (Number(file.id.split(" ")[1]) + 1) * 1000; // its time is in whole seconds
      return outputs.filter((o) => o.name === base(file.path) && o.size === file.size && o.ended < until).slice(0, TRIES).map((o) => ({ ...o, i, file }));
    });
    const { stdout } = await exec("sh", ["-c", SAME, "sh", ...pairs.flatMap((p, n) => [String(n), p.at, `${HOME}/${p.file.path}`])]);
    for (const { id, size, path } of fresh) makers.set(path, { id, size, task: null });
    for (const n of stdout.split("\n").filter(Boolean).reverse()) makers.get(pairs[n].file.path).task = pairs[n].task; // the latest is set last
  };
  // "Made by REPORT from kept.fq.gz", where REPORT opens the task
  const fillMaker = (line) => {
    const task = makers.get(line.dataset.path)?.task;
    line.hidden = !task;
    if (!task) return line.replaceChildren();
    const link = Object.assign(make("button", "", task.name || "a task"), { type: "button", title: `Open ${task.name || "the task"} in ${tes.name}: ${task.id}` });
    link.onclick = () => open(task.id, line.dataset.from);
    line.replaceChildren("Made by ", link);
    const names = (task.inputs ?? []).map((f) => base(f.path ?? "")).filter((name) => name && !name.startsWith("."));
    names.slice(0, INPUTS).forEach((name, i) => line.append(i ? ", " : " from ", make("code", "", name)));
    if (names.length > INPUTS) line.append(` and ${names.length - INPUTS} more`);
  };
  // The line for the file at `path`, which fills itself in once it is known. `from` is
  // where it is, if that isn't a view of the page.
  const maker = (path, from = "") => {
    const line = make("small", "maker");
    Object.assign(line.dataset, { path, from });
    fillMaker(line);
    return line;
  };

  return {
    one,
    maker,
    connect(run, getTasks) {
      exec = run;
      tasks = getTasks;
    },
    // What there is now. The first look, once the examples are in place, is the start.
    async look() {
      const { stdout } = await exec("sh", ["-c", FIND]);
      const all = stdout.split("\n").map((line) => /^(\d+ \d+) (\d+) regular.*?\|(.*)$/.exec(line)).filter(Boolean)
        .map(([, id, size, path]) => ({ id, size: Number(size), path: path.slice(HOME.length + 1) }));
      // by its ID too, as an example may have been moved
      atStart ??= new Set(all.flatMap(({ id, path }) => [id, path]));
      const now = all.filter(({ id, path }) => !atStart.has(id) && !atStart.has(path)).sort((a, b) => (a.path < b.path ? -1 : 1));
      if (JSON.stringify(now) === JSON.stringify(files)) return;
      await findMakers(now).catch((err) => console.debug("who made the results:", err));
      files = now;
      ready = null;
      for (const line of document.querySelectorAll(".maker")) fillMaker(line);
      for (const draw of watchers) draw();
    },
    // A list of them, for the panel (menu.js) and the Examples tab (main.js). With
    // `from`, which says where it is, there is nothing to see while there are none.
    list(from = "") {
      const box = make("div", "results"), head = make("div", "results-head"), rows = make("ul"), more = make("p", "hint");
      const all = Object.assign(make("button"), { type: "button", title: "Download every result, in one zip file", innerHTML: icon("download") });
      all.append("Download all");
      all.onclick = () => give(all, "all", "nf-ga4gh-results.zip", () => bytes("python3", ["-c", ZIP, ...files.map(({ path }) => `./${path}`)]));
      head.append(make("b", "", "Results"), all);
      box.append(head, rows, more);
      const draw = () => {
        box.hidden = Boolean(from) && !files.length;
        all.hidden = files.length < 2;
        rows.replaceChildren(...files.slice(0, ROWS).map(({ path, size }) => {
          const row = make("li"), what = make("div");
          what.append(make("code", "", `~/${path}`), maker(path, from));
          row.append(what, make("small", "", saySize(size)), one(path));
          return row;
        }));
        const rest = files.length - ROWS;
        more.replaceChildren(...[
          !files.length ? "The files that your runs make appear here, to download." : rest > 0 && `And ${rest} more, in Download all.`,
          "Reloading the page deletes them.",
        ].filter(Boolean).map((words) => make("span", "", words)));
      };
      watchers.add(draw);
      draw();
      return box;
    },
  };
}
