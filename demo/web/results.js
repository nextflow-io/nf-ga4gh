// The files that the visitor's runs have made, to download: a reload starts the machine
// afresh, and they are gone with it. A result is a file in the home folder that was not
// there at the start, but for what is hidden, the work folders, and the files they
// uploaded, which are on a file system of their own (-xdev).
//
// Each says which task made it. Nothing records where a workflow published a file from, so
// it is looked for: a task's output of the same name, with the same bytes, that was there
// before the file was. One with no such task says nothing. Each of that task's inputs is
// followed in the same way, by its path, to the task that wrote it: a tree, which ends at
// files that no task made. Nextflow's log has where those were copied from.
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
const INPUTS = 3; // of a task, that it names
const DEEP = 8; // tasks in a row, that the tree has
const LOOK = 2000; // bytes of a file that a look at it shows
const PEEK = `case "$1" in *.gz) gzip -dc < "$1" ;; *) cat < "$1" ;; esac 2> /dev/null | head -c ${LOOK}; [ -r "$1" ]`;
const SOURCES = "cat ~/.nextflow.log* ~/*/.nextflow.log* 2> /dev/null | grep 'oreign file' | cut -c1-700; true";
const SOURCE = /(?:Copying foreign file|found for foreign file) (\S+) (?:to work dir:|at) (\/.*)/;
const base = (path) => path.split("/").pop();
const local = (url = "") => url.replace(/^file:\/\//, "");

const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });
const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;

// `say` shows a line of text, and `open` a task, by its ID and where its link was. `look`
// and the downloads need the machine: `connect` has it, and a way to ask for its tasks.
export function setUpResults(say, open) {
  const watchers = new Set();
  const makers = new Map(); // by path: { id, size, task }, the task that made it, or null
  const unfolded = new Set(); // paths whose tree is open
  let writers = new Map(), sources = new Map(); // by path in the machine: the task that wrote a file, and where it was copied from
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
    button.onclick = () => give(button, path, name, () => bytes("cat", ["--", path]));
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
    writers = new Map(outputs.map((o) => [o.at, o.task]));
    sources = new Map((await exec("sh", ["-c", SOURCES])).stdout.split("\n").map((line) => SOURCE.exec(line)).filter(Boolean).map(([, from, to]) => [to, from]));
    const pairs = fresh.flatMap((file, i) => {
      const until = (Number(file.id.split(" ")[1]) + 1) * 1000; // its time is in whole seconds
      return outputs.filter((o) => o.name === base(file.path) && o.size === file.size && o.ended < until).slice(0, TRIES).map((o) => ({ ...o, i, file }));
    });
    const { stdout } = await exec("sh", ["-c", SAME, "sh", ...pairs.flatMap((p, n) => [String(n), p.at, `${HOME}/${p.file.path}`])]);
    for (const { id, size, path } of fresh) makers.set(path, { id, size, task: null });
    for (const n of stdout.split("\n").filter(Boolean).reverse()) makers.get(pairs[n].file.path).task = pairs[n].task; // the latest is set last
  };
  const inputsOf = (task) => (task.inputs ?? []).filter((f) => f.path && !base(f.path).startsWith("."));
  const taskLink = (task, from) => {
    const link = Object.assign(make("button", "task-link", task.name || "a task"), { type: "button", title: `Open ${task.name || "the task"} in ${tes.name}: ${task.id}` });
    link.onclick = () => open(task.id, from);
    return link;
  };
  const taskId = (task) => Object.assign(make("code", "task-id", task.id.slice(0, 8)), { title: task.id });
  // A file of the tree: its name shows how it starts, as what is in it says more than a
  // copy of it, which is there too
  const fileRow = (at, name) => {
    const row = make("div", "step");
    row.innerHTML = icon("file");
    if (!at.startsWith("/")) { // it isn't in the machine
      row.append(make("code", "", name));
      return [row];
    }
    const look = Object.assign(make("button", "peek", name), { type: "button", title: `See how ${name} starts` }), box = make("div", "peeked"), text = make("pre");
    look.setAttribute("aria-expanded", "false");
    box.hidden = true;
    look.onclick = async () => {
      box.hidden = !box.hidden;
      look.setAttribute("aria-expanded", String(!box.hidden));
      if (box.hidden) return;
      box.replaceChildren(text);
      text.textContent = "…";
      try {
        const start = await bytes("sh", ["-c", PEEK, "sh", at]), words = new TextDecoder().decode(start);
        text.textContent = !start.length ? "It is empty." : start.includes(0) ? "It isn't text." : `${words.trimEnd()}${start.length === LOOK ? "\n…" : ""}`;
        box.append(one(at));
      } catch (err) {
        console.debug("a look at a file:", err);
        text.textContent = "It could not be read. It may have been deleted.";
      }
    };
    row.append(look);
    return [row, box];
  };
  // What went into a task, as a list: each file, the task that made it, what went into
  // that, and so on. A task that is in the tree already isn't followed again.
  const tree = (task, from, seen = new Set()) => {
    const files = inputsOf(task), inside = make("ul");
    if (!files.length || seen.has(task.id) || seen.size >= DEEP) return null;
    seen.add(task.id);
    for (const f of files.slice(0, INPUTS)) {
      const at = local(f.url), li = make("li"), source = sources.get(at), writer = writers.get(at);
      li.append(...fileRow(at, base(f.path)));
      if (source) li.append(make("small", "source", source));
      if (writer) {
        const list = make("ul"), item = make("li"), line = make("div", "step"), before = tree(writer, from, seen);
        line.append(taskLink(writer, from), taskId(writer));
        item.append(line, ...(before ? [before] : []));
        list.append(item);
        li.append(list);
      }
      inside.append(li);
    }
    if (files.length > INPUTS) inside.append(make("li", "", `and ${files.length - INPUTS} more`));
    return inside;
  };
  // "Made by REPORT", where REPORT opens the task. In a list of results the words before it
  // unfold the tree; on the DRS tab, where there is less room, its inputs are named after it.
  const fillMaker = (line) => {
    const { path, from, tree: tall } = line.dataset, task = makers.get(path)?.task;
    line.hidden = !task;
    if (!task) return line.replaceChildren();
    if (tall) {
      const fold = Object.assign(make("button", "fold"), { type: "button", title: "Show how it was made, step by step", innerHTML: icon("chevron-right") });
      const head = make("div", "made"), steps = tree(task, from);
      if (!steps) { // nothing went into it
        head.append("Made by", taskLink(task, from), taskId(task));
        return line.replaceChildren(head);
      }
      fold.append("Made by");
      head.append(fold, taskLink(task, from), taskId(task));
      const draw = () => {
        steps.hidden = !unfolded.has(path);
        fold.setAttribute("aria-expanded", String(!steps.hidden));
      };
      fold.onclick = () => {
        if (!unfolded.delete(path)) unfolded.add(path);
        draw();
      };
      draw();
      return line.replaceChildren(head, steps);
    }
    line.replaceChildren("Made by ", taskLink(task, from));
    const names = inputsOf(task).map((f) => base(f.path));
    names.slice(0, INPUTS).forEach((name, i) => line.append(i ? ", " : " from ", make("code", "", name)));
    if (names.length > INPUTS) line.append(` and ${names.length - INPUTS} more`);
  };
  // The line for the file at `path`, which fills itself in once it is known. `from` is
  // where it is, if that isn't a view of the page.
  const maker = (path, from = "", tall = false) => {
    const line = make("div", "maker");
    Object.assign(line.dataset, { path, from, tree: tall ? "yes" : "" });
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
    // A list of them, for the panel (menu.js) and the Files tab (main.js). With
    // `from`, which says where it is, there is nothing to see while there are none.
    list(from = "") {
      const box = make("div", "results"), head = make("div", "results-head"), rows = make("ul"), more = make("p", "hint"), warning = make("div", "notice warning");
      const all = Object.assign(make("button"), { type: "button", title: "Download every result, in one zip file", innerHTML: icon("download") });
      all.append("Download all");
      all.onclick = () => give(all, "all", "nf-ga4gh-results.zip", () => bytes("python3", ["-c", ZIP, ...files.map(({ path }) => `./${path}`)]));
      head.append(make("h3", "", "Results"), all);
      warning.setAttribute("role", "note");
      warning.innerHTML = `<p class="notice-title">${icon("alert-triangle")} Warning</p><p>Reloading the page deletes these files. Download any that you want to keep.</p>`;
      box.append(head, rows, more, warning);
      const draw = () => {
        box.hidden = Boolean(from) && !files.length;
        all.hidden = files.length < 2;
        rows.replaceChildren(...files.slice(0, ROWS).map(({ path, size }) => {
          const row = make("li"), line = make("div", "result-line");
          line.append(make("code", "", `~/${path}`), make("small", "", saySize(size)), one(path));
          row.append(line, maker(path, from, true));
          return row;
        }));
        const rest = files.length - ROWS;
        more.textContent = !files.length ? "Files that your runs make appear here, to download." : rest > 0 ? `And ${rest} more, in Download all.` : "";
        more.hidden = !more.textContent;
        warning.hidden = !files.length;
      };
      watchers.add(draw);
      draw();
      return box;
    },
  };
}
