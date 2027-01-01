// The tasks of a TES server that has no dashboard, from GET /v1/tasks alone: newest first,
// and each one opens to show what it ran and printed (its FULL view).
import { tes } from "./tes.js";
import { EXAMPLES } from "./examples.js";
import { pills } from "./example-files.js";

const WAITING = /^(QUEUED|INITIALIZING|RUNNING|PAUSED|CANCELING|UNKNOWN)$/;
export const busy = (task) => !task.state || WAITING.test(task.state);
export const word = (state = "UNKNOWN") => state.toLowerCase().replaceAll("_", " ");
export const looks = (state) => (/^COMPLETE$/.test(state) ? "done" : /ERROR|CANCEL|PREEMPT/.test(state) ? "failed" : "busy");

const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });
function took(task) {
  const log = task.logs?.at(-1), from = Date.parse(log?.start_time ?? ""), to = Date.parse(log?.end_time ?? "");
  return to >= from ? `${((to - from) / 1000).toFixed(1)} s` : "";
}
const quoted = (args = []) => args.map((a) => (/^[\w@%+=:,./-]+$/.test(a) ? a : `'${a.replaceAll("'", "'\\''")}'`)).join(" ");
const size = (bytes) => (bytes < 1024 ? `${bytes} B` : bytes < 2 ** 20 ? `${(bytes / 1024).toFixed(1)} KiB` : `${(bytes / 2 ** 20).toFixed(1)} MiB`);

function fill(box, task) {
  const parts = [];
  const part = (title, text, tag = "pre") => text && parts.push(make("h3", "", title), make(tag, "", text));
  const files = (title, list = []) => {
    if (!list.length) return;
    const ul = make("ul");
    for (const f of list) ul.append(make("li", "", `${f.path ?? f.url}${f.size_bytes ? `, ${size(Number(f.size_bytes))}` : ""}`));
    parts.push(make("h3", "", title), ul);
  };
  const log = task.logs?.at(-1);
  task.executors?.forEach((e, i) => {
    const ran = log?.logs?.[i], n = task.executors.length > 1 ? ` ${i + 1}` : "";
    part(`Command${n}`, quoted(e.command));
    if (e.image && e.image !== "none") part("Image", e.image, "p");
    if (ran?.end_time) part("Exit code", String(ran.exit_code ?? 0), "p");
    part("Printed", ran?.stdout?.trimEnd());
    part("Printed as errors", ran?.stderr?.trimEnd());
  });
  files("Inputs", task.inputs);
  files("Outputs", log?.outputs?.length ? log.outputs : task.outputs);
  part("ID", task.id, "p");
  if (log?.system_logs?.length) { // which can be long
    const more = make("details", "task-log");
    more.append(make("summary", "", "What the server logged"), make("pre", "", log.system_logs.join("\n")));
    parts.push(more);
  }
  box.replaceChildren(...parts);
}

const NONE = "<b>No tasks yet.</b> Run a workflow to see them here:";

// `get` fetches a path under tes.endpoint, and `run` runs a command in the terminal.
// Returns what shows a list of tasks.
export function setUpTasks(box, get, run) {
  const rows = new Map(); // by the task's ID
  const list = make("div", "task-list");
  // nothing has run yet: the same block the diagram shows, with the same workflows
  const pick = make("div", "pick middle"), says = make("p"), row = make("div");
  row.setAttribute("role", "group");
  row.setAttribute("aria-label", "Workflows to run");
  says.innerHTML = NONE;
  pick.append(says, row);
  pills(row, EXAMPLES.filter((e) => e.run.command.startsWith("nextflow run ")), ({ run: { command } }) => run(command));
  box.replaceChildren(pick, list);
  const read = async (row) => {
    try {
      fill(row.body, await get(`/v1/tasks/${encodeURIComponent(row.id)}?view=FULL`));
      row.read = row.state;
    } catch {
      if (!row.read) row.body.textContent = `${tes.name} did not answer. Close this and open it to ask again.`;
    }
  };
  const show = (tasks) => {
    pick.hidden = tasks.length > 0;
    const now = new Set(tasks.map((t) => t.id));
    for (const [id, row] of rows) if (!now.has(id)) { row.el.remove(); rows.delete(id); }
    // by when they were made, where the server says so, else as it lists them
    const sorted = tasks.map((t, i) => [t, Date.parse(t.creation_time ?? "") || 0, i]).sort((a, b) => b[1] - a[1] || a[2] - b[2]).map(([t]) => t);
    sorted.forEach((task, i) => {
      let row = rows.get(task.id);
      if (!row) {
        const el = make("details", "task"), head = make("summary"), body = make("div", "task-body");
        row = { id: task.id, el, body, pill: make("span", "task-state"), name: make("b"), time: make("span", "task-time") };
        head.append(row.name, row.time, row.pill);
        el.append(head, body);
        el.ontoggle = () => el.open && row.read !== row.state && read(row);
        rows.set(task.id, row);
      }
      row.name.textContent = task.name || task.id;
      row.time.textContent = took(task);
      if (row.state !== task.state || !row.pill.textContent) {
        row.state = task.state;
        row.pill.textContent = word(task.state);
        row.pill.dataset.looks = looks(task.state);
        if (row.el.open) read(row);
      }
      if (list.children[i] !== row.el) list.insertBefore(row.el, list.children[i] ?? null);
    });
  };
  show.open = (id) => {
    const el = rows.get(id)?.el;
    if (!el) return;
    el.open = true;
    el.scrollIntoView({ block: "nearest" });
  };
  return show;
}
