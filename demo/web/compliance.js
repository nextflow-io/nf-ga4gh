// The Compliance view of the TES tasks tab: GA4GH's own tests for TES servers
// (examples/compliance.sh). Before they run it lists them, and each one opens to show the
// requests it sends; then it marks each as it finishes, and adds what it checked.
// It is drawn from the tests' own files, the test runner's log, and its report once
// that is written.
import { highlight } from "./code.js";
import { aboutTime, takesFor } from "./examples.js";
import { tes } from "./tes.js";

export const COMPLIANCE = "sh compliance.sh";

const REPORT = "/home/user/compliance-report.json", LOG = "/tmp/compliance.log";
const PAUSED = "/home/user/.compliance-paused"; // while it is there, compliance.sh starts no other test
// What it reads of the machine: whether the tests are running, what each is for, what the
// log says of them, and the report, unless it is the one that was read last
const reading = (known) => `cd /opt/compliance/tests || exit 1
pgrep -f '[c]ompliance_suite.cli' > /dev/null && echo running
[ -e ${PAUSED} ] && echo paused
echo @@; grep -H '^description:' *.yml
echo @@; grep -E 'Provided server|Initiating Test-|Compliance Test-|Skipping Test-|^Waited ' ${LOG} 2> /dev/null | sed 's/\x1b\[[0-9;]*m//g'
echo @@; stat -c %Y ${LOG} 2> /dev/null || echo 0
echo @@; at=$(stat -c %Y ${REPORT} 2> /dev/null || echo 0); echo $at
echo @@; [ $at = 0 ] || [ $at = ${known} ] || cat ${REPORT}`;
// The steps of every test, as JSON: the test runner's own way of reading its files, which
// puts the templates they share in their place. Read once, when the first test is opened.
const STEPS = `cd /opt/compliance && PYTHONPATH=lib python3 - << 'END'
import glob, json, os, yaml
def fill(x, args):
    if isinstance(x, dict): return {k: fill(v, args) for k, v in x.items()}
    if isinstance(x, list): return [fill(v, args) for v in x]
    for k, v in args.items():
        if x == "{" + k + "}": return v
    return x
def steps(jobs):
    for job in jobs:
        if "$ref" in job: yield from fill(yaml.safe_load(open(job["$ref"])), job.get("args", {}))
        else: yield job
print(json.dumps({os.path.basename(f)[:-4]: list(steps(yaml.safe_load(open(f))["jobs"])) for f in glob.glob("tests/*.yml")}))
END`;

const GROUPS = [["service_info", "Service info"], ["create_task", "Create tasks"], ["get_task", "Get a task"], ["list_tasks", "List tasks"], ["filter_task", "Filter tasks"], ["cancel_task", "Cancel tasks"], ["", "Other"]];
const groupOf = (name) => GROUPS.find(([start]) => name.startsWith(start))[1];
const nameOf = (path) => path.replace(/^.*\//, "").replace(/\.yml$/, "");
// What each test is for, in a few words. One that isn't here, as in a newer version of
// the test runner, has its own description.
const TITLES = {
  service_info: "Read the service info",
  create_task: "Create a task",
  create_task_backend_parameters: "Create a task with backend parameters",
  create_task_backend_parameters_negative: "Refuse an unknown backend parameter",
  create_task_functional: "Create a task and wait for it to finish",
  create_task_ignore_error: "Create a task that ignores an error",
  create_task_inputs: "Create a task with inputs",
  create_task_optional_filetype: "Create a task without file types",
  create_task_outputs: "Create a task with outputs",
  create_task_streamable: "Create a task with a streamable input",
  get_task_minimal: "Get the minimal view",
  get_task_basic: "Get the basic view",
  get_task_full: "Get the full view",
  list_tasks_minimal: "List the minimal view",
  list_tasks_basic: "List the basic view",
  list_tasks_full: "List the full view",
  list_tasks_page_size: "Limit the size of a page",
  list_tasks_page_token: "Get the next page",
  filter_task_by_name: "Filter by name",
  filter_task_by_state: "Filter by state",
  filter_task_by_tag: "Filter by tag",
  cancel_task: "Cancel a task",
  cancel_task_functional: "Cancel a task and wait for it to stop",
};
const plural = (n, word) => `${n} ${word}${n === 1 ? "" : "s"}`;

const make = (tag, className = "", ...inside) => {
  const el = document.createElement(tag);
  el.className = className;
  el.append(...inside);
  return el;
};
const icon = (name) => {
  const box = make("span");
  box.innerHTML = `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;
  return box.firstChild;
};

function parse(out) {
  const [running, descriptions, log, logAt, reportAt, report] = out.split(/^@@\n/m);
  const tests = descriptions.trim().split("\n").filter(Boolean).map((line) => {
    const [, file, text] = /^([^:]+):description:(.*)$/.exec(line);
    return { name: nameOf(file), about: TITLES[nameOf(file)] ?? text.trim() };
  });
  const state = {}; // by the test's name: running, PASS, FAIL or SKIP
  for (const [, name] of log.matchAll(/Initiating Test-\d+ for (\S+)/g)) state[nameOf(name)] = "running";
  for (const [, name, how] of log.matchAll(/Compliance Test-\d+ for (\S+) (successful|failed)/g)) state[nameOf(name)] = how === "failed" ? "FAIL" : "PASS";
  for (const [, name] of log.matchAll(/Skipping Test-\d+ for (\S+)/g)) state[nameOf(name)] = "SKIP";
  const waits = Object.fromEntries([...log.matchAll(/^Waited (\d+) s before (\S+)/gm)].map(([, secs, name]) => [nameOf(name), Number(secs)]));
  const [, server] = /Provided server: (\S+)/.exec(log) ?? [];
  return { running: running.includes("running"), paused: running.includes("paused"), waits, tests, state, server, logAt: Number(logAt), reportAt: Number(reportAt), report: report?.trim() };
}

// The report's tests, with their checks. A test's end is written as its start, so how
// long it took is until the next one starts, without the time that they were paused.
function results({ phases }, waits) {
  return phases.map((phase, i) => ({
    name: nameOf(phase.phase_name),
    about: TITLES[nameOf(phase.phase_name)] ?? phase.phase_description,
    status: phase.tests.length ? phase.status : "SKIP",
    seconds: phases[i + 1] ? (Date.parse(phases[i + 1].start_time) - Date.parse(phase.start_time)) / 1000 - (waits[nameOf(phases[i + 1].phase_name)] ?? 0) : 0,
    done: phase.tests,
  }));
}

const LOOKS = { PASS: ["check", "passed"], FAIL: ["x", "failed"], SKIP: ["", "skipped"], running: ["", "running"], stopped: ["", "stopped"] };
function mark(status) {
  const [name, said] = LOOKS[status] ?? ["", "not run"];
  const el = make("span", "result", ...(name ? [icon(name)] : []));
  el.dataset.looks = LOOKS[status] ? said : "waiting";
  el.setAttribute("role", "img");
  el.ariaLabel = el.title = said;
  return el;
}

// What the test runner says of a check that passed, in plainer words. What it says of one
// that failed is left as it is, to be looked up.
const PLAINER = [[/^Proper JSON format in request body/, "The request is valid JSON"], [/^Request Body Schema validation successful/, "The request follows the TES schema"],
  [/ Successful Response status code$/, "The status is the expected one"], [/^Response Schema validation successful/, "The response follows the TES schema"],
  [/^Filter-\d+ passed/, "The values are the expected ones"]];
const plainer = (message) => PLAINER.find(([says]) => says.test(message))?.[1] ?? message;

function checks(step) {
  const list = make("ul", "checks");
  for (const { status, message, case_name, log_messages = [] } of step.cases) {
    const item = make("li", "", mark(status), make("span", "", status === "PASS" ? plainer(message || case_name) : message || case_name));
    const log = log_messages.filter((line) => line && line !== "No logs for success").join("\n");
    if (status !== "PASS" && log) item.lastChild.append(make("pre", "", log));
    list.append(item);
  }
  return list;
}

// The statuses that the tests expect. The TES standard has 200 alone, for each endpoint.
const STATUSES = { 200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found", 500: "Internal Server Error" };

// What a step sends, and what has to come back
function request({ operation, endpoint, query_parameters = [], request_body, response = {}, polling, env_vars, filter = [] }) {
  const query = query_parameters.flatMap((p) => Object.entries(p)).flatMap(([k, v]) => [v].flat().map((one) => `${k}=${one}`)).join("&");
  const line = make("p", "request", make("b", "", operation), " ", make("code", "", `/v1${endpoint}${query ? `?${query}` : ""}`), " ");
  const code = Object.keys(response)[0] ?? "200", status = make("b", "status", [code, STATUSES[code]].filter(Boolean).join(" "));
  status.dataset.kind = code[0];
  line.append(make("span", "wants", icon("arrow-right"), " expects ", status));
  const parts = [line];
  if (request_body) {
    const pre = make("pre");
    pre.innerHTML = highlight(request_body.trim(), "body.json");
    parts.push(pre);
  }
  const wants = [];
  for (const { path, size, value } of filter) {
    const what = path.replace("$response.", "");
    if (value !== undefined) wants.push(`${what} ${/^\s*\{/.test(value) ? "with the same values" : `of ${value}`}`);
    if (size !== undefined && value === undefined) wants.push(`${size} in ${what}`);
  }
  const also = [wants.length && `Expects ${wants.join(", ")}`, polling && `Asks every ${polling.interval} s until the task ${env_vars?.check_cancel ? "is cancelled" : "has finished"}`].filter(Boolean);
  if (also.length) parts.push(make("p", "expects", also.join(". ")));
  return parts;
}

// The server they are for, without which a result says little
const tested = (server) => (server && server.replace(/\/$/, "") !== tes.endpoint ? server : [tes.name, tes.version].filter(Boolean).join(" "));

// `run` starts the tests in the terminal, and `source` is where a test's file is on the
// web. Returns `asked`, for when something else started them, and `look`, which reads the
// machine again: `exec` runs a command there. `stop` ends the tests, or takes them out of
// the queue if they haven't started.
export function setUpCompliance(box, run, source, stop) {
  const title = make("b", "compliance-title"), note = make("p", "hint"), bar = make("progress");
  const again = make("button", "primary", icon("player-play"), make("span")), save = make("button", "", icon("download"), "Report");
  const hold = make("button"), end = make("button", "", icon("player-stop"), make("span"));
  const list = make("div", "compliance-tests");
  title.setAttribute("role", "status");
  bar.setAttribute("aria-label", "Tests finished");
  again.type = save.type = hold.type = end.type = "button";
  save.title = "Download the report (JSON)";
  box.append(make("div", "compliance-head", title, make("div", "compliance-buttons", again, hold, end, save), note), bar, list);

  let report = null, text = "", at = 0, waiting = false, idle = 0, known = [], read = null, steps = null;
  let unwanted = 0; // until when a run that shows up is one that was cancelled as it was being typed
  let cut = false; // the run was paused or stopped, so how long it took says little
  again.onclick = () => run(COMPLIANCE);
  // Between two tests: one that is under way is finished first (compliance.sh)
  hold.onclick = async () => {
    const pause = hold.dataset.does === "pause";
    cut = true;
    hold.disabled = true;
    try {
      await exec(pause ? `touch ${PAUSED}` : `rm -f ${PAUSED}`);
    } catch (err) {
      console.debug("compliance:", err); // busy: the button can be pressed again
    }
    hold.disabled = false;
    again.ownerDocument.dispatchEvent(new Event("viewchange")); // look again now
  };
  end.onclick = () => {
    const started = !waiting;
    cut ||= started;
    waiting = false;
    unwanted = Date.now() + 5000;
    end.disabled = true;
    if (!started) ready(plain());
    stop();
    exec?.(`rm -f ${PAUSED}`).catch((err) => console.debug("compliance:", err)); // compliance.sh does too, as it starts
  };
  save.onclick = () => {
    const url = URL.createObjectURL(new Blob([text], { type: "application/json" }));
    Object.assign(document.createElement("a"), { href: url, download: "compliance-report.json" }).click();
    setTimeout(() => URL.revokeObjectURL(url), 10_000);
  };

  // The rows stay, and only what changes in them is drawn again: one can be open, and
  // being read, while the tests run.
  const rows = new Map(), groups = new Map(); // by the test's name, and the group's
  const open = async (row) => {
    if (!row.el.open) return;
    const { test } = row, drawn = `${Boolean(steps)} ${test.done ? at : ""}`;
    if (row.drawn === drawn) return;
    row.drawn = drawn;
    const ran = test.done ?? [], sends = steps?.[test.name] ?? [];
    const parts = [], count = Math.max(ran.length, sends.length);
    for (let i = 0; i < count; i++) {
      const about = ran[i]?.test_description || sends[i]?.description || ran[i]?.test_name || "";
      parts.push(make("h3", "", count > 1 ? `${i + 1}. ${about}` : about), ...(sends[i] ? request(sends[i]) : []), ...(ran[i] ? [checks(ran[i])] : []));
    }
    if (!steps) parts.push(make("p", "hint", read ? "Reading the test…" : "The requests can't be read now. Close this and open it to try again."));
    const link = Object.assign(make("a", "", icon("brand-github"), "GitHub source"), { href: source(test.name), target: "_blank", rel: "noopener" });
    row.body.replaceChildren(...parts, make("p", "source", link));
  };
  let exec = null;
  const opened = (row) => {
    row.drawn = null;
    if (row.el.open && !steps) {
      read ??= exec(STEPS).then((out) => { steps = JSON.parse(out); })
        .catch((err) => console.debug("compliance:", err)) // busy, or stopped: the next one opened asks again
        .finally(() => {
          read = null;
          for (const each of rows.values()) open(each);
        });
    }
    open(row);
  };
  const draw = (tests) => {
    for (const test of tests) {
      if (rows.has(test.name)) continue;
      const row = { mark: make("span"), time: make("span", "task-time"), body: make("div", "task-body") };
      row.el = make("details", "task compliance-test", make("summary", "", row.mark, make("b", "", test.about), row.time), row.body);
      row.el.ontoggle = () => opened(row);
      rows.set(test.name, row);
      const name = groupOf(test.name);
      if (!groups.has(name)) groups.set(name, { el: make("section"), count: make("span", "task-time"), rows: [] });
      groups.get(name).rows.push(row);
    }
    if (known.length !== rows.size) {
      known = [...rows.keys()];
      list.replaceChildren(...GROUPS.filter(([, name]) => groups.has(name)).map(([, name]) => {
        const group = groups.get(name);
        group.el.replaceChildren(make("h3", "", name, group.count), make("div", "compliance-group", ...group.rows.map((row) => row.el)));
        return group.el;
      }));
    }
    const failed = tests.filter((t) => t.status === "FAIL");
    for (const test of tests) {
      const row = rows.get(test.name), before = row.test?.status;
      row.test = test;
      if (before !== test.status || !row.mark.dataset.looks) {
        const now = mark(test.status);
        row.mark.replaceWith(now);
        row.mark = now;
        if (test.status === "FAIL" && test.done && failed.length === 1) row.el.open = true;
      }
      const count = test.done?.reduce((n, step) => n + step.cases.length, 0);
      row.time.textContent = [count && plural(count, "check"), test.seconds >= 1 && `${test.seconds} s`].filter(Boolean).join(", ");
      open(row);
    }
    for (const { count, rows: own } of groups.values()) {
      const passed = own.filter((row) => row.test.status === "PASS").length;
      count.textContent = own.some((row) => row.test.status) ? `${passed} of ${own.length} passed` : String(own.length);
    }
  };

  const show = ({ said, more = "", server, tests, busy = false, paused = false, whole = false, looks = "" }) => {
    box.dataset.ran = tests.length ? "yes" : "no"; // nothing yet: the head sits in the middle
    title.replaceChildren(...(looks ? [mark(looks)] : []), said);
    note.textContent = [tested(server), more].filter(Boolean).join(" · ");
    again.hidden = busy;
    hold.hidden = !busy || waiting;
    end.hidden = !busy;
    end.disabled = false;
    end.lastChild.textContent = waiting ? "Cancel" : "Stop";
    end.title = waiting ? "Don't run the tests" : "Stop the tests. Those that have finished keep their results";
    if (hold.dataset.does !== (paused ? "resume" : "pause")) {
      hold.dataset.does = paused ? "resume" : "pause";
      hold.className = paused ? "primary" : "";
      hold.replaceChildren(icon(paused ? "player-play" : "player-pause"), paused ? "Resume" : "Pause");
      hold.title = paused ? "Go on with the next test" : "Pause once the test that is running has finished";
    }
    again.lastChild.textContent = whole || tests.some((t) => t.status) ? "Run again" : "Run";
    save.hidden = !whole;
    bar.hidden = !busy;
    bar.max = tests.length || 1;
    bar.value = tests.filter((t) => t.status && t.status !== "running").length;
    if (tests.length) draw(tests);
  };
  const plain = () => [...rows.values()].map(({ test: { name, about } }) => ({ name, about })); // none of them run yet
  const ready = (tests) => show({
    said: "TES v1.1 compliance tests", tests,
    more: [tests.length && plural(tests.length, "test"), `about ${aboutTime(takesFor(COMPLIANCE))}`].filter(Boolean).join(" · "),
  });
  ready([]);

  return {
    // whether the run that has just ended was paused or stopped on the way; asked once
    wasCut() {
      const was = cut;
      cut = false;
      return was;
    },
    asked() {
      waiting = true;
      unwanted = 0;
      idle = 0;
      show({ said: "Starting the tests…", more: "They start once the terminal is free.", tests: plain(), busy: true });
    },
    async look(run, terminalBusy) {
      exec = run;
      const now = parse(await exec(reading(at)));
      if (now.report) {
        text = now.report;
        report = JSON.parse(text);
      }
      at = now.reportAt;
      if (!at) report = null; // deleted
      // the log is a test ahead of the report until the last one is over
      const over = now.tests.length > 0 && now.tests.every(({ name }) => now.state[name] && now.state[name] !== "running");
      if (now.running && Date.now() < unwanted) return stop();
      if (now.running) waiting = false;
      else if (waiting && (terminalBusy || idle++ < 3)) return;
      waiting = false;
      if (now.running) {
        const tests = now.tests.map((t) => ({ ...t, status: now.state[t.name] })), done = tests.filter((t) => t.status && t.status !== "running").length;
        const failed = tests.filter((t) => t.status === "FAIL").length;
        const far = `${done} of ${plural(tests.length, "test")} finished${failed ? `, ${failed} failed` : ""}`;
        const still = tests.some((t) => t.status === "running"); // what a pause waits for
        show({
          said: now.paused && !still ? `Paused: ${far}` : !Object.keys(now.state).length ? "Starting the tests…" : far,
          more: now.paused && still ? "Pausing after this test…" : "", paused: now.paused, server: now.server, tests, busy: true,
        });
      } else if (now.logAt && !over && now.logAt > at) {
        show({ said: "Stopped before the end", more: "The tests did not all run.", tests: now.tests.map((t) => ({ ...t, status: now.state[t.name] === "running" ? "stopped" : now.state[t.name] })) });
      } else if (report) {
        const tests = results(report, now.waits), passed = tests.filter((t) => t.status === "PASS").length, skipped = tests.filter((t) => t.status === "SKIP").length;
        const { summary, phases } = report, count = summary.passed + summary.failed, all = passed === tests.length - skipped;
        const seconds = (Date.parse(phases.at(-1).end_time) - Date.parse(phases[0].start_time)) / 1000 - Object.values(now.waits).reduce((sum, secs) => sum + secs, 0);
        show({
          said: all ? `All ${plural(passed, "test")} passed` : `${passed} of ${plural(tests.length - skipped, "test")} passed`, looks: all ? "PASS" : "FAIL", whole: true, tests,
          more: [summary.failed ? `${summary.passed} of ${count} checks passed` : plural(count, "check"), `${seconds}\u00a0s`].join(" · "), server: report.platform_name,
        });
      } else ready(now.tests);
    },
  };
}
