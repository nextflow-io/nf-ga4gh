// The files that the visitor's runs have made, to download: a reload starts the machine
// afresh, and they are gone with it. A result is a file in the home folder that was not
// there at the start, but for what is hidden, the work folders, and the files they
// uploaded, which are on a file system of their own (-xdev).
import { HOME } from "./examples.js";
import { saySize } from "./picked.js";
import { save } from "./live.js";

const ROWS = 8; // that a list shows: the zip has them all
const MOST = 2 ** 29; // bytes at once: more than the machine has room to make
// Links are followed: Nextflow publishes them unless it is told to copy
const FIND = `find ${HOME} -xdev \\( -name work -o -name '.*' \\) -prune -o \\( -type f -o -type l \\) -exec stat -L -c '%i %Y %s %F|%n' {} + 2> /dev/null; true`;
const ZIP = `import io, sys, zipfile
out = io.BytesIO()
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED, strict_timestamps=False) as z:
    for name in sys.argv[1:]: z.write(name)
sys.stdout.buffer.write(out.getvalue())`;

const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });
const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;

// `say` shows a line of text. `look` and the downloads need the machine: `connect` has it.
export function setUpResults(say) {
  const watchers = new Set();
  let exec = null, atStart = null, files = [], ready = null; // ready: a file that waits for another tap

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

  return {
    one,
    connect(run) {
      exec = run;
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
      files = now;
      ready = null;
      for (const draw of watchers) draw();
    },
    // A list of them, for the panel (menu.js) and the Examples tab (main.js). With
    // `quiet`, there is nothing to see while there are none.
    list(quiet = false) {
      const box = make("div", "results"), head = make("div", "results-head"), rows = make("ul"), more = make("p", "hint");
      const all = Object.assign(make("button"), { type: "button", title: "Download every result, in one zip file", innerHTML: icon("download") });
      all.append("Download all");
      all.onclick = () => give(all, "all", "nf-ga4gh-results.zip", () => bytes("python3", ["-c", ZIP, ...files.map(({ path }) => `./${path}`)]));
      head.append(make("b", "", "Results"), all);
      box.append(head, rows, more);
      const draw = () => {
        box.hidden = quiet && !files.length;
        all.hidden = files.length < 2;
        rows.replaceChildren(...files.slice(0, ROWS).map(({ path, size }) => {
          const row = make("li");
          row.append(make("code", "", `~/${path}`), make("small", "", saySize(size)), one(path));
          return row;
        }));
        const rest = files.length - ROWS;
        more.textContent = !files.length ? "The files that your runs make are listed here, to download. Reloading the page deletes them."
          : rest > 0 ? `And ${rest} more, in Download all. Reloading the page deletes them.` : "Reloading the page deletes them.";
      };
      watchers.add(draw);
      draw();
      return box;
    },
  };
}
