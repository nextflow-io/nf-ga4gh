// The Diagram tab: the workflow that was run last, or an earlier one, drawn from
// what the machine says of it. Nextflow's log has the DRS objects it asked for and the tasks it
// sent; the TES server has the tasks' states, times and files; drs-lite has what was
// published. What happened is played in order, slowly enough to follow, on the
// guide's diagram (diagram.js), with this run's names in place of the guide's.
import { showDiagram } from "./diagram.js";
import { name } from "./tour.js";
import { tes } from "./tes.js";
import { EXAMPLES } from "./examples.js";
import { pills } from "./example-files.js";
import { LOCAL, serverName } from "./drs.js";

const NEXTFLOW = {
  started: /Launcher - \$> (.*)/,
  launched: /Launching `(.+?)` \[(.+?)\]/,
  copied: /Copying foreign file (drs:\S+) to work dir: (.*)/,
  kept: /Local cache found for foreign file (drs:\S+) at (.*)/,
  // by the script itself, as splitFasta() does, not to copy it for a task
  opened: /^(?!.*\[FileTransfer-).*\[DRS\] Opening input stream for: (drs:\S+)/,
  asked: /\[DRS\] Resolving object: (drs:\S+)/,
  sent: /\[TES\] Created task with ID: (\S+), name: (.*)/,
  reused: /\[(\w\w\/\w+)\] Cached process > (.*)/,
  finished: /Task completed > TaskHandler\[id: \d+; name: (.*?); status: .*workDir: (.*?)[\s\]]/,
  failed: /Session aborted -- Cause: (.*)/,
  over: /Execution complete -- Goodbye/,
};
const MONTHS = "JanFebMarAprMayJunJulAugSepOctNovDec";
const base = (path) => path.split("/").pop();
const quote = (text) => `'${text.replaceAll("'", "'\\''")}'`;
const server = (host) => serverName(host) ?? cut(host, 16);
const FAILED = /ERROR|CANCEL|PREEMPT/;

export const RUNS = 10; // to choose from: Nextflow keeps this many logs in a folder
// Prints whether Nextflow is running, what is needed of the logs of the last `nextflow run`s, in the home folder
// or one in it, newest first, then the scripts of the tasks in `folders`. Of the runs in `known`, by the
// time that their log starts with, only the last one's log is printed.
export const command = (folders, known = []) => `ps -o args | grep -q 'bin/[n]extflow .*run ' && echo "@@ running"; n=0
for f in $(ls -t ~/.nextflow.log* ~/*/.nextflow.log* 2>/dev/null); do
  first=$(head -n 1 "$f")
  case $first in *'Launcher - '*' run '*) ;; *) continue ;; esac
  n=$((n + 1)); [ $n -gt ${RUNS} ] && break
  [ $n -gt 1 ] && case '|${known.join("|")}|' in *"|$(echo "$first" | cut -c1-19)|"*) continue ;; esac
  echo "@@ log"
  grep -E 'Launcher - |Launching .* \\[|foreign file drs:|\\[DRS\\] Resolving|\\[DRS\\] Opening input stream|Created task with ID|Cached process >|Task completed >|Session aborted|Execution complete' "$f" | cut -c1-700
done
for d in ${folders.map(quote).join(" ")}; do echo "@@ $d"; tail -n +2 "$d/.command.sh" 2>/dev/null | head -n 12 | cut -c1-200; echo; done`;

// The log's lines, as { kind, at (ms), found }
export function readLog(text, year = new Date().getUTCFullYear()) {
  const lines = [];
  for (const line of text.split("\n")) {
    const stamp = /^(\w{3})-(\d\d) (\d\d):(\d\d):(\d\d)\.(\d{3}) /.exec(line);
    if (!stamp) continue;
    const at = Date.UTC(year, MONTHS.indexOf(stamp[1]) / 3, ...stamp.slice(2).map(Number));
    for (const [kind, pattern] of Object.entries(NEXTFLOW)) {
      const found = pattern.exec(line);
      if (found) lines.push({ kind, at, found });
    }
  }
  return lines;
}

const folderOf = (task) => task.inputs?.find((f) => base(f.url) === ".command.run")?.url.replace(/\/[^/]*$/, "") ?? "";
// nf-ga4gh sends its files as file:// URLs, and once sent paths, which are what Nextflow's log has
const withPaths = (task) => {
  const paths = (files) => files?.map((f) => ({ ...f, url: f.url?.replace(/^file:\/\//, "") }));
  return { ...task, inputs: paths(task.inputs), outputs: paths(task.outputs), logs: task.logs?.map((log) => ({ ...log, outputs: paths(log.outputs) })) };
};
const visible = (files = []) => files.filter((f) => !base(f.path).startsWith("."));

// What happened in the run, in order: { id, at, step, text, ... }. Null before any run.
export function whatHappened(lines, allTasks, objects, running = false) {
  const first = (kind) => lines.find((l) => l.kind === kind);
  const start = first("started");
  if (!start) return null;
  const launched = first("launched");
  const run = {
    id: `${start.at}`, command: start.found[1], script: launched ? launched.found[1] : "", name: launched?.found[2] ?? "",
    start: start.at, end: first("over")?.at ?? (running ? undefined : lines.at(-1).at), error: first("failed")?.found[1].replace(/^-$/, "stopped") ?? (first("over") || running ? undefined : "stopped"), tasks: [], origins: {},
  };
  const events = [{ id: "start", at: start.at, step: 0, text: "Nextflow starts" }];
  const add = (id, at, step, text, more = {}) => events.push({ id, at, step, text, ...more });
  const object = (uri) => uri.replace(/^drs:\/\/[^/]*\//, "");
  const host = (uri) => uri.split("/")[2];
  for (const { kind, at, found } of lines) {
    if (kind === "copied" || kind === "kept") run.origins[found[2]] = object(found[1]);
    if (kind === "kept") add(`kept ${found[1]}`, at, 0, `Already has ${object(found[1])} from an earlier run`, { object: object(found[1]) });
    if (kind === "copied") {
      const asked = lines.find((l) => l.kind === "asked" && l.found[1] === found[1] && l.at >= at);
      if (!asked) continue;
      add(`ask ${found[1]}`, asked.at, 1, `The DRS client asks ${server(host(found[1]))} for ${object(found[1])}`, { object: object(found[1]), host: host(found[1]) });
      // the log doesn't say when the file has arrived: it is before a task that reads it is sent
      const reader = allTasks.find((t) => t.inputs?.some((f) => f.url === found[2]));
      const sent = reader && lines.find((l) => l.kind === "sent" && l.found[1] === reader.id);
      if (sent) add(`get ${found[1]}`, Math.min(asked.at + 50, sent.at - 1), 2, `${server(host(found[1]))} sends the file, ${base(found[2])}`, { object: object(found[1]), host: host(found[1]) });
    }
    if (kind === "opened" && !events.some((e) => e.id === `ask ${found[1]}`)) {
      const about = { object: object(found[1]), host: host(found[1]), direct: true };
      const sent = lines.find((l) => l.kind === "sent" && l.at >= at);
      add(`ask ${found[1]}`, at, 1, `The DRS client asks ${server(about.host)} for ${about.object}`, about);
      add(`get ${found[1]}`, Math.min(at + 50, sent ? sent.at - 1 : Infinity), 2, `${server(about.host)} sends ${base(about.object)}, which Nextflow reads itself`, about);
    }
    if (kind === "reused") add(`reuse ${found[1]}`, at, 0, `${found[2]} is reused from an earlier run`);
    if (kind !== "sent") continue;
    const [, id, name] = found, task = allTasks.find((t) => t.id === id);
    const folder = task ? folderOf(task) : "", log = task?.logs?.at(-1), executor = log?.logs?.[0];
    const outputs = visible(log?.outputs).map((f) => ({ name: base(f.path), size: Number(f.size_bytes), url: f.url }));
    const printed = log?.outputs?.find((f) => base(f.path) === ".command.out" && Number(f.size_bytes));
    if (!outputs.length && printed) outputs.push({ name: ".command.out", size: Number(printed.size_bytes), url: printed.url });
    const failed = FAILED.test(task?.state ?? "");
    run.tasks.push({ id, name, folder, failed, outputs, exit: executor?.end_time ? executor.exit_code ?? 0 : undefined,
      ms: executor?.end_time && Date.parse(executor.end_time) - Date.parse(executor.start_time),
      inputs: visible(task?.inputs).map((f) => ({ name: base(f.path), url: f.url, from: run.origins[f.url] })) });
    add(`send ${id}`, at, 3, `The TES client sends ${name} to ${tes.name}`, { task: id, state: "QUEUED" });
    const began = Date.parse(executor?.start_time ?? log?.start_time ?? "");
    if (began) add(`run ${id}`, Math.max(began, at + 1), 4, `${tes.name} runs ${name}`, { task: id, state: "RUNNING" });
    const ended = Date.parse(executor?.end_time ?? "");
    if (ended && outputs.length && !failed) add(`write ${id}`, Math.max(ended, at + 2), 5,
      outputs[0].name === ".command.out" ? `${name} prints its output` : `${name} writes ${outputs.map((f) => f.name).join(", ")}`, { task: id });
    const seen = folder && lines.find((l) => l.kind === "finished" && l.found[2] === folder);
    if (seen && /COMPLETE/.test(task.state) || failed) add(`done ${id}`, Math.max(at + 3, seen?.at ?? (Date.parse(log?.end_time ?? "") || at + 3)), 6,
      failed ? `${tes.name} reports that ${name} failed: ${task.state}` : `${tes.name} reports that ${name} is complete`, { task: id, state: task.state, failed });
  }
  // drs-lite's times are in whole seconds
  const written = new Map(run.tasks.flatMap((t) => t.outputs.map((f) => [f.name, t.id])));
  for (const o of objects) {
    const at = Date.parse(o.updated_time ?? o.created_time);
    if (!written.has(base(o.id)) || at < run.start - 1000 || (run.end && at > run.end)) continue;
    const done = events.find((e) => e.id === `done ${written.get(base(o.id))}`);
    if (done) add(`publish ${o.id} ${at}`, Math.max(at, done.at + 1), 7, `Nextflow publishes ${base(o.id)}: a new DRS object`, { object: o.id, fresh: true });
  }
  if (run.end) add("end", Math.max(run.end, ...events.map((e) => e.at + 1)), 0,
    run.error ? (run.error === "stopped" ? "Nextflow was stopped, or could not start" : `Nextflow stops: ${run.error}`) : `Done in ${((run.end - run.start) / 1000).toFixed(1)} s`, { failed: Boolean(run.error) });
  return { run, events: events.sort((a, b) => a.at - b.at) };
}

// ---- the run as a tour (tour.js) of the guide's diagram

const esc = (s) => String(s).replace(/[&<>"]/g, (c) => `&#${c.charCodeAt()};`);
const [G, B, A, R] = ["green", "blue", "amber", "red"].map((color) => (text) => name(color)(esc(text)));
// a name with its middle left out, if it is long: its end says what it is
const cut = (s, max) => (s.length <= max ? s : `${s.slice(0, Math.ceil(max / 2) - 1)}…${s.slice(s.length - Math.floor(max / 2))}`);
const start = (s, max) => (s.length <= max ? s : `${s.slice(0, max - 1)}…`);
const short = (task) => task.split(":").pop(); // of a process in a workflow in a workflow
const title = (file) => (file === ".command.out" ? "its output" : file);

const CLIENTS = { drs: ["drs-client", "drs"], tes: ["tes-client", "tes"] };
const LEGS = {
  1: (e) => ({ color: "green", icon: "search", label: `${base(e.object)}?`, between: CLIENTS.drs, say: `The ${G("DRS client")} asks ${G(server(e.host))} for ${G(cut(e.object, 28))}.` }),
  2: (e) => ({ color: "green", icon: "file-text", label: base(e.object), between: CLIENTS.drs, ...(e.direct
    ? { say: `${G(server(e.host))} sends the file, which Nextflow reads itself.` }
    : { also: ["work", "files"], say: `${G(server(e.host))} sends the file, and Nextflow stages it for the task.` }) }),
  3: (e, t) => ({ color: "blue", icon: "clipboard-list", label: t.name, between: CLIENTS.tes, say: `The ${B("TES client")} posts ${B(t.name)} to ${B(tes.name)}.` }),
  4: (e, t) => ({ color: "blue", icon: "player-play", label: "run", between: ["tes", "task"], say: `${B(tes.name)} runs ${B(t.name)}${t.inputs.length ? `, which reads ${esc(cut(t.inputs[0].name, 28))}` : ""}.` }),
  5: (e, t) => ({ color: "blue", icon: "file-plus", label: "write", between: ["task", "work"], say: `${B(t.name)} writes ${esc(cut(title(t.outputs[0].name), 28))} to the ${A("work directory")}.` }),
  6: (e, t) => ({ color: "blue", icon: e.failed ? "x" : "circle-check", label: e.state, answer: true, between: CLIENTS.tes,
    say: `The ${B("TES client")} asks ${B(tes.name)} about ${B(t.name)}: ${e.failed ? R(e.state) : esc(e.state)}.` }),
  7: (e) => ({ color: "amber", icon: "upload", label: base(e.object), between: ["nextflow", "drs"], also: ["work", "files"], say: `${A("Nextflow")} publishes ${esc(cut(base(e.object), 28))}, a new object in ${G("drs-lite")}.` }),
};
const CHAPTER = ["", "Ask", "Get", "Submit", "Run", "Write", "Check", "Publish"];

// What the names in the guide's diagram are in a run: `r` has the run, and the
// task, files and object of the step. site.mjs checks that none is left out.
const json = (s) => JSON.stringify(s).slice(1, -1);
const line = (r, i, max) => start(r.script[i] ?? "", max);
export const TEXTS = {
  // this is what did run
  "or Sprocket, py-tes, …": () => "",
  "or Sprocket,": () => "",
  "py-tes, …": () => "",
  "or TESK, Poiesis, …": () => "",
  "drs-lite": (r) => server(r.shown),
  ":5000": (r) => (r.shown === LOCAL ? ":5000" : "public"),
  "each file in ~/drs is an object": (r, max, text) => (r.shown === LOCAL ? text : "outside this tab"),
  "run main.nf": (r) => (r.file ? `run ${cut(r.file, 16)}` : ""),
  "file('drs://localhost:5000/data/input.txt')": (r) => (r.usesDrs ? `file('drs://${cut(`${r.host}/${r.object}`, 41)}')` : "no drs:// inputs in this run"),
  "asks the server for the object, then for the URL of its file,": (r, max, text) => (r.usesDrs ? text : ""),
  "which Nextflow stages for the task": (r, max, text) => (r.usesDrs ? (r.direct ? "which Nextflow reads itself" : text) : ""),
  "becomes a file for the task": (r, max, text) => (r.usesDrs ? (r.direct ? "is read by Nextflow itself" : text) : ""),
  "drs://localhost:5000/": (r) => (r.usesDrs ? `drs://${cut(r.host, 26)}/` : "no drs:// inputs in this run"),
  "  data/input.txt": (r) => (r.usesDrs ? `  ${cut(r.object, 28)}` : ""),
  // what the arrows that aren't there would be for, on a phone
  "GET /objects/…": (r, max, text) => (r.usesDrs ? text : ""),
  "the file": (r, max, text) => (r.usesDrs ? text : ""),
  "publish the result": (r, max, text) => (r.usesDrs ? text : ""),
  "data/input.txt": (r) => cut(r.object, 24),
  "results/": (r) => (r.published ? `${cut(r.published.replace(/\/?[^/]*$/, ""), 22)}/` : ""),
  "  output.txt": (r) => (r.published ? `  ${cut(base(r.published), 22)}` : ""),
  "MY_TASK": (r) => cut(r.task ? short(r.task.name) : "none yet", 17),
  "command … > output.txt": (r) => line(r, 0, 25),
  "input.txt": (r, max) => cut(r.input, max),
  "staged by Nextflow": (r) => (r.input ? more(r.task.inputs, "staged by Nextflow") : ""),
  "from Nextflow": (r) => (r.input ? more(r.task.inputs, "from Nextflow") : ""),
  "the input, staged": (r) => (r.input ? more(r.task.inputs, "the input, staged") : ""),
  "output.txt": (r, max) => cut(r.output, max),
  "written by the task": (r) => (r.output ? more(r.task.outputs, "written by the task") : ""),
  "from the task": (r) => (r.output ? more(r.task.outputs, "from the task") : ""),
  "the result": (r) => (r.output ? more(r.task.outputs, r.output === ".command.out" ? "what it printed" : "the result") : ""),
  "0: it worked": (r) => (r.task?.exit === undefined ? "" : `${r.task.exit}: it ${r.task.exit ? "failed" : "worked"}`),
  '  "id": "data/input.txt",': (r) => `  "id": "${json(cut(r.object, 34))}",`,
  '   "data/input.txt",': (r) => `   "${json(cut(r.object, 24))}",`,
  '  "self_uri": "drs://localhost:5000/data/input.txt",': (r) => `  "self_uri": "drs://${json(cut(`${r.host}/${r.object}`, 39))}",`,
  '  "size": 373,': (r) => `  "size": ${r.size || "…"},`,
  ' "size": 373,': (r) => ` "size": ${r.size || "…"},`,
  '  "checksums": [{ "type": "sha-256", "checksum": "4d446d…" }],': (r) => `  "checksums": [{ "type": "sha-256", "checksum": "${r.sum.slice(0, 6)}…" }],`,
  '{ "name": "MY_TASK (1)",': (r) => (r.task ? `{ "name": "${json(cut(r.task.name, 22))}",` : "{"),
  '  "inputs":  [{ "path": "/work/input.txt", … }, …],': (r) => `  "inputs":  [{ "path": "/work/${json(cut(r.input || ".command.sh", 24))}", … }, …],`,
  '  "outputs": [{ "path": "/work/output.txt", … }, …] }': (r) => `  "outputs": [{ "path": "/work/${json(cut(r.output || ".command.out", 24))}", … }, …] }`,
  '    "/work/input.txt" }, …],': (r) => `    "/work/${json(cut(r.input || ".command.sh", 16))}" }, …],`,
  '  "/work/output.txt" }]}': (r) => `  "/work/${json(cut(r.output || ".command.out", 17))}" }]}`,
  "# the script of the process": (r) => line(r, 0, 40),
  "command \\": (r) => line(r, 1, 40),
  "  input.txt > output.txt": (r) => (r.script.length > 3 ? "…" : line(r, 2, 40)),
  "command input.txt \\": (r) => line(r, 0, 50),
  "  > output.txt": (r) => (r.script.length > 2 ? "…" : line(r, 1, 50)),
};
const more = (files, text) => (files.length > 1 ? `and ${files.length - 1} more` : text);
const unescape = (s) => s.replaceAll("&lt;", "<").replaceAll("&gt;", ">").replaceAll("&quot;", '"').replaceAll("&amp;", "&");
export const textsOf = (svg) => [...svg.matchAll(/(<text[^>]*>)([^<]*)/g)].map((m) => unescape(m[2]));

const PICK = "<b>No diagram yet.</b> Run a workflow to watch it here:";
const UNUSED = new Set(["drs-client", "drs"]);

// Draws in `box`; until a workflow has been run, there is only a choice of them.
// `type` runs a command in the terminal. The page calls update() with what it
// polls, and a way to run a command
// in the machine out of sight. `shown` says whether it can be seen, and `news` is told
// how many runs haven't been, and whether one is under way.
export function setUpLive(box, type, shown, news) {
  box.innerHTML = `
    <div class="flow-head" hidden><code></code><select aria-label="Run to show" title="Run to show" hidden></select><span class="flow-state" role="status"></span>
      <span class="flow-save" hidden><button class="icon-button" type="button" aria-expanded="false" aria-label="Save this diagram" title="Save this diagram"><svg class="icon" aria-hidden="true"><use href="icons.svg#download"/></svg></button>
        <div hidden><button type="button" data-save="svg"><b>Animated SVG</b><span class="hint">Small and sharp, for a README</span></button>
          <button type="button" data-save="gif"><b>GIF</b><span class="hint">For chats, slides and the rest</span></button></div></span></div>
    <figure class="diagram flow-figure" hidden>
      <div id="live"></div>
      <figcaption class="diagram-player" hidden>
        <button class="diagram-play icon-button" type="button"></button>
        <div class="timeline">
          <div class="scrubber" role="slider" tabindex="0" aria-label="Timeline of the run"><div class="track"></div><div class="handle"></div></div>
          <div class="chapters"></div>
        </div>
        <button class="diagram-back icon-button" type="button" aria-label="Show the whole diagram" title="Show the whole diagram" hidden>
          <svg class="icon" aria-hidden="true"><use href="icons.svg#arrows-minimize"/></svg></button>
      </figcaption>
    </figure>
    <ol class="flow-events"></ol>
    <div class="pick flow-pick"><p>${PICK}</p><div role="group" aria-label="Workflows to run"></div></div>`;
  const $ = (selector) => box.querySelector(selector);
  // those that aren't Nextflow's have no log to draw
  pills($(".flow-pick div"), EXAMPLES.filter((e) => e.run.command.startsWith("nextflow run ")), ({ run: { command } }) => {
    starting(command);
    type(command);
  });
  let run = null, events = [], objects = []; // the run that is shown
  let runs = [];          // the last ones, newest first: { run, events, objects, log: the time its log starts with }
  let earlier = false;    // one was picked that isn't the last: it stays until another starts
  let tour = null, drawing = false, again = false; // again: it has been played to its end
  let looked = 0;         // when the last run that was looked at started
  let waiting = "";       // a run that a button has started, until Nextflow's log has it
  const scripts = new Map(); // of each task's folder

  const story = {
    prefix: "live-", title: "A workflow that was run", describe: "How it went over the GA4GH TES and DRS APIs. The list under the diagram has its steps.",
    legs: [], chapters: [], over: true,
    get seconds() { return again ? 2.6 : Math.max(0.8, Math.min(1.7, 24 / this.legs.length)); }, // the first time, it has a run to keep up with
    loop: false, shown,
    // the leg from which a file is there
    made(item, at) {
      const t = taskAt(at), index = (test) => story.legs.findIndex((leg) => test(leg.event));
      if (!t) return Infinity;
      const none = (i) => (i < 0 ? Infinity : i);
      if (item.made === 7) return none(index((e) => e.step === 7));
      if (item.made === 5) return none(index((e) => e.task === t.id && (e.step === 5 || (e.step === 6 && e.failed))));
      const sent = index((e) => e.step === 3 && e.task === t.id), got = index((e) => e.step === 2 && t.inputs.some((f) => f.from === e.object));
      return got < 0 ? sent : Math.min(sent, got);
    },
    // how much shows of what has no part in the run: its arrows not at all, its boxes a little
    unused: (item) => (!run ? undefined : [1, 2].includes(item.step) && !asks() || item.step === 7 && !usesDrs() ? 0 : !usesDrs() && UNUSED.has(item.in) ? 0.2 : undefined),
    label(svg, at, narrow) {
      const num = /class="num"[^>]*>(\d)</.exec(svg);
      if (num) return svg.replace(/(class="num"[^>]*>)\d/, `$1${numbered(Number(num[1]))}`);
      const r = about(at), files = narrow && /class="code mono"/.test(svg) ? 16 : 24;
      return svg.replace(/(<text[^>]*>)([^<]*)/g, (all, tag, text) => {
        const says = TEXTS[unescape(text)];
        return says ? tag + esc(says(r, files, unescape(text))) : all;
      });
    },
  };
  setUpSave($(".flow-save"), async (type, progress) => {
    const { toSvg, toGif } = await import("./export.js");
    const about = { command: run.command, state: $(".flow-state").textContent };
    const blob = await (type === "svg" ? toSvg : toGif)(story, about, progress);
    return new File([blob], `${base(run.script || "workflow").replace(/\.nf$/, "").replace(/[^\w.-]+/g, "-") || "workflow"}.${type}`, { type: blob.type });
  });
  const usesDrs = () => events.some((e) => e.object);
  // Without a DRS object to ask for, a run begins with what is the guide's step 3
  const asks = () => events.some((e) => e.step === 1);
  const numbered = (step) => (asks() ? step : Math.max(1, step - 2));
  const taskOf = (id) => run?.tasks.find((t) => t.id === id);

  // The task that a leg is about: for a file that is fetched, the one that reads it
  function taskAt(at) {
    const event = story.legs[at]?.event;
    if (!event) return run?.tasks.at(-1);
    if (event.task) return taskOf(event.task);
    return run.tasks.find((t) => (event.step === 7 ? t.outputs : t.inputs).some((f) => (event.step === 7 ? f.name === base(event.object) : f.from === event.object))) ?? run.tasks[0];
  }
  function about(at) {
    const task = taskAt(at), event = story.legs[at]?.event;
    const read = event && [1, 2].includes(event.step) ? event.object : task?.inputs.find((f) => f.from)?.from;
    const object = read ?? events.find((e) => e.object && !e.fresh)?.object ?? objects[0]?.id ?? "";
    const o = objects.find((x) => x.id === object);
    const host = events.find((e) => e.object === object && e.host)?.host ?? LOCAL;
    return {
      shown: event?.step === 7 ? LOCAL : host, // it publishes to the machine's own
      file: run?.script ?? "", usesDrs: usesDrs(), host, direct: events.some((e) => e.direct && e.object === object), task, object, size: o?.size ?? 0, sum: o?.checksums?.find((c) => c.type === "sha-256")?.checksum ?? "",
      published: (event?.fresh ? event : events.findLast((e) => e.fresh))?.object ?? "",
      input: task?.inputs[0]?.name ?? "", output: task?.outputs[0]?.name ?? "",
      script: (scripts.get(task?.folder) ?? "").split("\n"),
    };
  }

  function retell(another) {
    // what comes in late goes in its place, and the step that is playing plays on
    const before = story.legs.length, playing = story.legs[tour?.at]?.event.id;
    story.legs = events.filter((e) => e.step).map((event) => {
      const task = event.task && taskOf(event.task);
      const leg = LEGS[event.step](event, task && { ...task, name: cut(short(task.name), 26) });
      return { ...leg, label: cut(leg.label, 20), step: event.step, number: numbered(event.step), event };
    });
    // the same step, for one task after another, is one chapter
    story.chapters = [];
    story.legs.forEach((leg, i) => {
      const last = story.chapters.at(-1);
      if (last && story.legs[i - 1].step === leg.step) last[2]++;
      else story.chapters.push([CHAPTER[leg.step], i, 1]);
    });
    story.over = Boolean(run.end);
    $(".chapters").classList.toggle("tight", story.chapters.length > 5);
    $(".chapters").classList.toggle("many", story.chapters.length > 10);
    $(".chapters").classList.toggle("crowded", story.chapters.length > 12);
    $(".chapters").classList.toggle("most", story.chapters.length > 18);
    if (another || story.legs.length !== before) tour?.changed(another, story.legs.findIndex((leg) => leg.event.id === playing));
    else tour?.redrawn();
  }

  function draw() {
    const some = Boolean(waiting || run); // else there is nothing to show yet
    $(".flow-head").hidden = $(".flow-figure").hidden = !some;
    $(".flow-pick p").innerHTML = some ? "Run another:" : PICK;
    $(".flow-save").hidden = !run?.end || !story.legs.length;
    if (some) $(".flow-head code").textContent = waiting || run.command;
    $(".flow-head code").hidden = !(select.hidden = Boolean(waiting) || runs.length < 2);
    choices();
    if (waiting) {
      $(".flow-state").textContent = "Starting…";
      $(".flow-state").dataset.is = "running";
    }
    if (waiting || !run) return;
    const state = run.end ? (run.error ? (run.error === "stopped" ? "Stopped" : "Failed") : `Done in ${((run.end - run.start) / 1000).toFixed(1)} s`) : run.tasks.length ? "Running…" : "Starting…";
    if ($(".flow-state").textContent !== state) $(".flow-state").textContent = state;
    $(".flow-state").dataset.is = run.end ? (run.error ? "failed" : "done") : "running";
    // each step, to go to it, and what it is about, to look at in the terminal
    const list = $(".flow-events"), focus = list.contains(document.activeElement) && document.activeElement.dataset.key;
    list.replaceChildren(...events.map((e) => {
      const li = document.createElement("li");
      li.dataset.id = e.id;
      li.innerHTML = `<time>${Math.max(0, (e.at - run.start) / 1000).toFixed(1)} s</time>${e.step ? `<b aria-hidden="true">${numbered(e.step)}</b>` : "<span></span>"}`;
      const text = document.createElement(e.step ? "button" : "span");
      text.textContent = e.text;
      if (e.failed) text.className = "failed";
      if (e.step) {
        li.dataset.color = LEGS_COLOR[e.step];
        Object.assign(text, { type: "button", title: "Show this step", onclick: () => {
          const leg = story.legs.findIndex((l) => l.event.id === e.id);
          if (leg < 0) return;
          tour?.goTo(leg);
          box.scrollTo({ top: 0, behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth" });
        } });
        text.dataset.key = e.id;
      }
      li.append(text);
      const command = lookAt(e);
      if (command) {
        const look = document.createElement("button");
        Object.assign(look, { type: "button", className: "look", textContent: "Look", title: `Type ${command}`, onclick: () => type(command) });
        look.dataset.key = `look ${e.id}`;
        li.append(look);
      }
      return li;
    }));
    if (focus) [...list.querySelectorAll("[data-key]")].find((b) => b.dataset.key === focus)?.focus();
    mark();
  }
  // the runs to choose from, made again only when they have changed: the list can be open
  const select = $(".flow-head select");
  function choices() {
    const options = runs.map(({ run: r }) => [r.id, `${r.command.replace(/^nextflow run /, "")}, ${new Date(r.start).toLocaleTimeString([], { timeStyle: "medium" })}${r.error ? ` (${r.error === "stopped" ? "stopped" : "failed"})` : ""}`]);
    if (JSON.stringify(options) !== select.dataset.has) {
      select.replaceChildren(...options.map(([id, text]) => new Option(text, id)));
      select.dataset.has = JSON.stringify(options);
    }
    if (run) select.value = run.id;
  }
  select.onchange = () => show(runs.find((r) => r.run.id === select.value), true);
  function show(one, another) {
    ({ run, events, objects } = one);
    earlier = one !== runs[0];
    if (another) again = Boolean(one.seen); // it is played slowly once
    retell(another);
    draw();
  }

  // the list follows the diagram
  function mark() {
    if (tour?.ended && run?.end) again = runs.find((r) => r.run === run).seen = true;
    const now = tour?.ended ? null : story.legs[tour?.at]?.event.id;
    for (const li of $(".flow-events").children) li.classList.toggle("now", li.dataset.id === now);
  }
  setInterval(() => shown() && mark(), 200);

  const path = (p) => {
    const s = p.replace(/^\/home\/user\//, "~/").replace(/\/(\w\w\/\w{6})\w{20,}\//, "/$1*/");
    return /^[\w.~*/-]+$/.test(s) ? s : quote(p);
  };
  function lookAt(e) {
    if (e.step === 1 || e.step === 7) return `curl -s ${e.host ?? LOCAL}/ga4gh/drs/v1/objects/${/^[\w./-]+$/.test(e.object) ? e.object : quote(encodeURI(e.object))} | jq`;
    const task = taskOf(e.task);
    if (e.step === 3 && task.folder) return `cat ${path(`${task.folder}/.command.sh`)}`;
    if (e.step === 5) return `head ${path(task.outputs[0].url)}`;
  }

  function tell() {
    if (shown() && runs.length) looked = runs[0].run.start;
    news(runs.filter((r) => r.run.start > looked).length, runs.length > 0 && !runs[0].run.end);
  }

  // the diagram, the first time that it is looked at
  async function open() {
    tell();
    if (drawing || !shown() || !(waiting || run)) return;
    drawing = true;
    try {
      tour = await showDiagram($("#live"), $(".diagram-player"), $(".diagram-back"), story);
    } catch (err) {
      drawing = false;
      throw err;
    }
  }

  // from a click until Nextflow's log has it, which can take a while
  function starting(command) {
    waiting = command;
    if (earlier) show(runs[0], true);
    else draw();
    box.scrollTo(0, 0);
    open().catch(console.debug);
  }

  let reading = false;
  return {
    // for web/stats.js: the last run that has ended, as [its command, how many ms it took]
    get last() {
      const done = runs.find((r) => r.run.end)?.run;
      return done && [done.command.replace(/^nextflow run /, ""), done.end - done.start];
    },
    get over() { return !runs.length || Boolean(runs[0].run.end); },
    open,
    starting,
    // the terminal is at its prompt: whatever was starting has run, or could not
    idle() {
      if (!waiting) return;
      waiting = "";
      draw();
    },
    async update(sent, nowObjects, read) {
      if (reading) return;
      reading = true;
      try {
        const tasks = sent.map(withPaths);
        const folders = tasks.map(folderOf).filter((f) => f && !scripts.has(f)).slice(0, 20);
        const known = runs.filter((r) => r.run.end).map((r) => r.log);
        const parts = (await read(command(folders, known))).split(/^@@ /m);
        const running = parts.some((p) => p.startsWith("running"));
        for (const part of parts.filter((p) => p.startsWith("/"))) {
          const at = part.indexOf("\n"), script = part.slice(at + 1).trim();
          if (script) scripts.set(part.slice(0, at), script);
        }
        const found = parts.filter((p) => p.startsWith("log\n")).map((p) => p.slice(4)).map((log, i) => {
          const all = whatHappened(readLog(log), tasks, nowObjects, running && i === 0);
          return all && { ...all, objects: nowObjects, log: log.slice(0, 19) };
        }).filter(Boolean);
        if (!found.length) return;
        const last = found[0], another = last.run.id !== runs[0]?.run.id;
        for (const one of found) one.seen = runs.find((r) => r.run.id === one.run.id)?.seen;
        runs = [...found, ...runs.filter((r) => !found.some((f) => f.run.id === r.run.id))].sort((a, b) => b.run.start - a.run.start).slice(0, RUNS);
        if (another) waiting = "";
        show((!another && earlier && runs.find((r) => r.run.id === run.id)) || last, another);
        await open();
      } finally {
        reading = false;
      }
    },
  };
}

// The menu to save the diagram with. A GIF takes a while to make, and phones only
// open their share sheet right after a tap: if that was too long ago, it takes another.
function setUpSave(box, make) {
  const [opener, menu] = box.children;
  const open = (on) => {
    menu.hidden = !on;
    opener.ariaExpanded = String(on);
  };
  opener.onclick = () => open(menu.hidden);
  document.addEventListener("pointerdown", (e) => box.contains(e.target) || open(false));
  box.addEventListener("keydown", (e) => {
    if (e.key !== "Escape" || menu.hidden) return;
    e.stopPropagation();
    open(false);
    opener.focus();
  });
  for (const b of menu.children) {
    const hint = b.querySelector(".hint"), usual = hint.textContent;
    let file = null; // made, but not saved yet
    b.onclick = async () => {
      try {
        if (!file) {
          for (const other of menu.children) other.disabled = true;
          hint.textContent = "Drawing…";
          file = await make(b.dataset.save, (done) => { hint.textContent = `Drawing… ${Math.round(done * 100)}%`; });
        }
        if (await save(file)) open(false);
        else return void (hint.textContent = "Ready: tap to save");
        hint.textContent = usual;
        file = null;
      } catch (err) {
        console.error(err);
        hint.textContent = "That didn't work";
        file = null;
      } finally {
        for (const other of menu.children) other.disabled = false;
      }
    };
  }
}
export async function save(file) {
  if (matchMedia("(pointer: coarse)").matches && navigator.canShare?.({ files: [file] })) {
    try {
      await navigator.share({ files: [file] });
    } catch (err) {
      if (err.name === "NotAllowedError") return false;
      if (err.name !== "AbortError") throw err; // it was closed again
    }
    return true;
  }
  const a = Object.assign(document.createElement("a"), { href: URL.createObjectURL(file), download: file.name });
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 60000);
  return true;
}
const LEGS_COLOR = { 1: "green", 2: "green", 3: "blue", 4: "blue", 5: "blue", 6: "blue", 7: "amber" };
