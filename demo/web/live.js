// The Diagram tab: the workflow that was run last, drawn from what the machine
// says of it. Nextflow's log has the DRS objects it asked for and the tasks it
// sent; Funnel has the tasks' states, times and files; drs-lite has what was
// published. What happened is played in order, slowly enough to follow.
// (The guide's diagram, diagram.js, explains drs.nf; this one is any workflow.)
const NEXTFLOW = {
  started: /Launcher - \$> (.*)/,
  launched: /Launching `(.+?)` \[(.+?)\]/,
  copied: /Copying foreign file (drs:\S+) to work dir: (.*)/,
  kept: /Local cache found for foreign file (drs:\S+) at (.*)/,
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
const human = (n) => (n < 1024 ? `${n} B` : n < 2 ** 20 ? `${(n / 1024).toFixed(1)} KiB` : `${(n / 2 ** 20).toFixed(1)} MiB`);
const FAILED = /ERROR|CANCEL|PREEMPT/;

// Prints whether Nextflow is running, what is needed of the log of the last `nextflow run`, in the home folder
// or one in it, then the scripts of the tasks in `folders`.
export const command = (folders) => `ps -o args | grep -q 'bin/[n]extflow .*run ' && echo "@@ running"; echo "@@ log"
for f in $(ls -t ~/.nextflow.log* ~/*/.nextflow.log* 2>/dev/null); do
  head -n 1 "$f" | grep -q 'Launcher - .* run ' || continue
  grep -E 'Launcher - |Launching .* \\[|foreign file drs:|\\[DRS\\] Resolving|Created task with ID|Cached process >|Task completed >|Session aborted|Execution complete' "$f" | cut -c1-700
  break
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
  for (const { kind, at, found } of lines) {
    if (kind === "copied" || kind === "kept") run.origins[found[2]] = object(found[1]);
    if (kind === "kept") add(`kept ${found[1]}`, at, 0, `Already has ${object(found[1])} from an earlier run`, { object: object(found[1]) });
    if (kind === "copied") {
      const asked = lines.find((l) => l.kind === "asked" && l.found[1] === found[1] && l.at >= at);
      if (!asked) continue;
      add(`ask ${found[1]}`, asked.at, 1, `The DRS client asks drs-lite for ${object(found[1])}`, { object: object(found[1]) });
      // the log doesn't say when the file has arrived: it is before a task that reads it is sent
      const reader = allTasks.find((t) => t.inputs?.some((f) => f.url === found[2]));
      const sent = reader && lines.find((l) => l.kind === "sent" && l.found[1] === reader.id);
      if (sent) add(`get ${found[1]}`, Math.min(asked.at + 50, sent.at - 1), 2, `drs-lite sends the file, ${base(found[2])}`, { object: object(found[1]) });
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
    add(`send ${id}`, at, 3, `The TES client sends ${name} to Funnel`, { task: id, state: "QUEUED" });
    const began = Date.parse(executor?.start_time ?? log?.start_time ?? "");
    if (began) add(`run ${id}`, Math.max(began, at + 1), 4, `Funnel runs ${name}`, { task: id, state: "RUNNING" });
    const ended = Date.parse(executor?.end_time ?? "");
    if (ended && outputs.length && !failed) add(`write ${id}`, Math.max(ended, at + 2), 5,
      outputs[0].name === ".command.out" ? `${name} prints its output` : `${name} writes ${outputs.map((f) => f.name).join(", ")}`, { task: id });
    const seen = folder && lines.find((l) => l.kind === "finished" && l.found[2] === folder);
    if (seen && /COMPLETE/.test(task.state) || failed) add(`done ${id}`, Math.max(at + 3, seen?.at ?? (Date.parse(log?.end_time ?? "") || at + 3)), 6,
      failed ? `Funnel reports that ${name} failed: ${task.state}` : `Funnel reports that ${name} is complete`, { task: id, state: task.state, failed });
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

const WIRES = { 1: "GET object", 2: "the file", 7: "publish", 3: "POST task", 6: "GET state", 5: "writes" };
const wire = (step, back = "") => `<div class="flow-wire ${back}" data-step="${step}"><b>${step}</b><span>${WIRES[step]}</span><i></i></div>`;

function h(tag, attrs = {}, ...inside) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "onclick") el.onclick = v;
    else if (v !== undefined && v !== false) el.setAttribute(k, v === true ? "" : v);
  }
  el.append(...inside.filter((x) => x !== undefined && x !== false));
  return el;
}

// Draws in `box`. `type` runs a command in the terminal (and with `true`, stays
// here). The page calls update() with what it polls, and a way to run a command
// in the machine out of sight.
export function setUpLive(box, type) {
  box.innerHTML = `
    <div class="flow-none">
      <p>Run a workflow, and this shows what it does, as it does it: the DRS objects it reads and publishes, and its tasks on Funnel.</p>
      <p class="flow-start"><button type="button" data-cmd="nextflow run hello.nf">Run hello.nf</button> <button type="button" data-cmd="nextflow run drs.nf">Run drs.nf</button></p>
    </div>
    <div class="flow-run" hidden>
      <div class="flow-head"><code></code><span class="flow-state" role="status"></span>
        <button type="button" class="flow-again"><svg class="icon" aria-hidden="true"><use href="icons.svg#refresh"/></svg><span>Replay</span></button></div>
      <p class="flow-now" aria-hidden="true"></p>
      <div class="flow">
        <section class="flow-box nextflow" data-in="0"><h3>Workflow</h3><h4 class="flow-script"></h4><p class="flow-name"></p>
          <div class="flow-part drs" data-in="1 2 7"><h4>DRS client</h4><p></p></div>
          <div class="flow-part tes" data-in="3 6"><h4>TES client</h4><p></p></div></section>
        <div class="flow-wires drs">${wire(1)}${wire(2, "back")}${wire(7)}</div>
        <section class="flow-box drs" data-in="1 2 7"><h3>GA4GH DRS server</h3><h4>drs-lite</h4><ul class="flow-objects"></ul></section>
        <div class="flow-wires tes">${wire(3)}${wire(6)}</div>
        <section class="flow-box tes" data-in="3 4 6"><h3>GA4GH TES server</h3><h4>Funnel</h4><ul class="flow-tasks"></ul></section>
        <div class="flow-down" data-step="4"><b>4</b><span>runs</span><i></i></div>
        <section class="flow-box work" data-in="5"><h3>Work directory</h3><p class="flow-folder"></p><ul class="flow-files"></ul></section>
        <div class="flow-wires task">${wire(5, "back")}</div>
        <section class="flow-box task" data-in="4 5"><h3>Task</h3><h4 class="flow-task"></h4><p class="flow-exit"></p><pre class="flow-code"></pre></section>
      </div>
      <ol class="flow-events"></ol>
    </div>`;
  const $ = (selector) => box.querySelector(selector);
  for (const b of box.querySelectorAll("[data-cmd]")) b.onclick = () => {
    type(b.dataset.cmd, true);
    // it can take a while: the machine may still be starting, and then Nextflow
    const none = $(".flow-none"), text = none.firstElementChild, was = text.textContent;
    text.textContent = `Starting ${b.dataset.cmd}…`;
    none.classList.add("starting");
    setTimeout(() => {
      text.textContent = was;
      none.classList.remove("starting");
    }, 40000);
  };

  let run = null, events = [], objects = [];
  let shown = new Set(), now = null; // the events that have been played, and the last of them
  let picked = null;                 // the task that was selected, else the one at work
  let timer = 0, isShown = () => false;
  const scripts = new Map();         // of each task's folder

  // Plays the next event, and waits: less if many are waiting
  function play() {
    clearTimeout(timer);
    timer = 0;
    if (!isShown()) return;
    const waiting = events.filter((e) => !shown.has(e.id));
    if (waiting.length) {
      now = waiting[0];
      shown.add(now.id);
      timer = setTimeout(play, waiting.length > 40 ? 60 : Math.max(200, 900 - 25 * waiting.length));
    } else if (now && run.end) now = null; // the end: nothing is under way
    draw();
  }
  $(".flow-again").onclick = () => {
    [shown, picked, now] = [new Set(), null, null];
    play();
  };

  // Keeps what is there if it would be the same, so that focus and scroll stay
  const drawn = new Map();
  function fill(selector, key, make) {
    const text = JSON.stringify(key);
    if (drawn.get(selector) === text) return;
    drawn.set(selector, text);
    const el = $(selector), focus = el.contains(document.activeElement) && document.activeElement.dataset.key;
    el.replaceChildren(...[make()].flat());
    if (focus) [...el.querySelectorAll("[data-key]")].find((b) => b.dataset.key === focus)?.focus();
  }
  const words = (selector, text) => { if ($(selector).textContent !== text) $(selector).textContent = text; };

  function draw() {
    $(".flow-none").hidden = Boolean(run);
    $(".flow-run").hidden = !run;
    if (!run) return;
    const past = events.filter((e) => shown.has(e.id)), over = past.at(-1)?.id === "end";
    const has = (id) => shown.has(id);
    words(".flow-head code", run.command);
    words(".flow-state", over ? (run.error ? (run.error === "stopped" ? "Stopped" : "Failed") : `Done in ${((run.end - run.start) / 1000).toFixed(1)} s`) : "Running…");
    $(".flow-state").dataset.is = over ? (run.error ? "failed" : "done") : "running";
    $(".flow-again").disabled = !over;
    words(".flow-script", run.script || "Nextflow");
    words(".flow-name", run.name);
    words(".flow-now", past.at(-1)?.text ?? "");

    // the wires that have been used, and the one in use
    for (const el of box.querySelectorAll("[data-step]")) {
      const step = Number(el.dataset.step);
      el.classList.toggle("used", past.some((e) => e.step === step));
      const on = now?.step === step;
      if (on && el.dataset.now !== now.id) { // again, from its start
        el.classList.remove("now");
        void el.offsetWidth;
      }
      el.dataset.now = on ? now.id : "";
      el.classList.toggle("now", on);
    }
    for (const el of box.querySelectorAll("[data-in]")) el.classList.toggle("now", now ? el.dataset.in.split(" ").includes(String(now.step)) : false);
    const usesDrs = events.some((e) => e.object);
    for (const el of box.querySelectorAll(".flow > .drs, .flow-part.drs")) el.classList.toggle("unused", !usesDrs);
    words(".flow-part.drs p", usesDrs ? "turns drs:// inputs into files" : "no drs:// inputs in this run");
    const sent = run.tasks.filter((t) => has(`send ${t.id}`));
    words(".flow-part.tes p", sent.length ? `${sent.length} task${sent.length > 1 ? "s" : ""} sent` : "turns each process into tasks");

    // drs-lite: this run's objects first
    const used = new Set(events.filter((e) => e.object).map((e) => e.object));
    const fresh = new Set(events.filter((e) => e.fresh).map((e) => e.object));
    const list = objects.filter((o) => !fresh.has(o.id) || past.some((e) => e.fresh && e.object === o.id))
      .sort((a, b) => used.has(b.id) - used.has(a.id)).slice(0, 6);
    fill(".flow-objects", [list.map((o) => [o.id, o.size]), now?.object, [...fresh]], () => list.map((o) =>
      h("li", { class: now?.object === o.id ? "now" : undefined }, h("button", { type: "button", "data-key": o.id, title: `Fetch drs://localhost:5000/${o.id} over the DRS API`,
        onclick: () => type(`curl -s localhost:5000/ga4gh/drs/v1/objects/${o.id} | jq`) }, o.id), h("small", {}, fresh.has(o.id) ? `new, ${human(o.size)}` : human(o.size)))));

    // Funnel's tasks, and the one that is looked at
    const state = (t) => past.filter((e) => e.task === t.id && e.state).at(-1)?.state;
    const task = sent.find((t) => t.id === picked) ?? sent.find((t) => t.id === past.filter((e) => e.task).at(-1)?.task);
    fill(".flow-tasks", [sent.map((t) => [t.id, state(t)]), task?.id], () => (sent.length ? sent.map((t) =>
      h("li", {}, h("button", { type: "button", "data-key": t.id, "aria-pressed": String(t === task), title: `Show ${t.name}`, onclick: () => {
        picked = t.id;
        draw();
      } }, t.name), h("small", { class: `state-${state(t)}` }, state(t).replace("_ERROR", " ERROR").toLowerCase())))
      : h("li", { class: "hint" }, "no tasks yet")));

    const wrote = task && has(`write ${task.id}`), done = task && has(`done ${task.id}`);
    words(".flow-task", task?.name ?? "");
    words(".flow-exit", !task ? "none yet" : done && task.exit !== undefined ? `exit ${task.exit}, ${(task.ms / 1000).toFixed(1)} s` : has(`run ${task.id}`) ? "running" : "waiting");
    words(".flow-code", (task && scripts.get(task.folder)) ?? "");
    const short = (path) => path.replace(/^\/home\/user\//, "~/").replace(/\/(\w\w\/\w{6})\w+/, "/$1*");
    words(".flow-folder", task?.folder ? short(task.folder).replace(/^~\//, "").replace("*", "…") : "");
    const files = task ? [...task.inputs.map((f) => ({ ...f, note: f.from ? "from drs-lite" : "input" })),
      ...(wrote || (done && task.failed) ? task.outputs.map((f) => ({ ...f, note: `written, ${human(f.size)}` })) : [])] : [];
    fill(".flow-files", files, () => files.map((f) => {
      const path = short(f.url);
      return h("li", {}, h("button", { type: "button", "data-key": f.url, title: "Show it in the terminal",
        onclick: () => type(`head ${/^[\w.~*/-]+$/.test(path) ? path : quote(f.url)}`) }, f.name === ".command.out" ? "output" : f.name), h("small", {}, f.note));
    }));

    fill(".flow-events", [past.map((e) => [e.id, e.text]), now?.id], () => past.map((e) => h("li", { class: `${e === now ? "now" : ""}${e.failed ? " failed" : ""}` },
      h("time", {}, `${Math.max(0, (e.at - run.start) / 1000).toFixed(1)} s`), h("b", { "data-of": e.step, "aria-hidden": e.step ? undefined : "true" }, e.step ? String(e.step) : ""), h("span", {}, e.text))));
  }

  let reading = false;
  draw();
  return {
    get over() { return !run || Boolean(run.end); },
    async update(tasks, nowObjects, read, whetherShown) {
      isShown = whetherShown;
      if (reading) return;
      reading = true;
      try {
        const folders = tasks.map(folderOf).filter((f) => f && !scripts.has(f)).slice(0, 20);
        const parts = (await read(command(folders))).split(/^@@ /m);
        const running = parts.some((p) => p.startsWith("running")), i = parts.findIndex((p) => p.startsWith("log\n"));
        const log = parts[i], rest = parts.slice(i + 1);
        for (const part of rest) {
          const at = part.indexOf("\n"), script = part.slice(at + 1).trim();
          if (script) scripts.set(part.slice(0, at), script);
        }
        const all = whatHappened(readLog(log), tasks, nowObjects, running);
        if (!all) return;
        if (all.run.id !== run?.id) [shown, picked, now] = [new Set(), null, null];
        [run, events, objects] = [all.run, all.events, nowObjects];
        if (!timer) play();
      } finally {
        reading = false;
      }
    },
  };
}
