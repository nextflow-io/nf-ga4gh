// The Compliance view of the TES tasks tab: GA4GH's own tests for TES servers
// (examples/compliance.sh), test by test as they finish, then what each one checked.
// It is drawn from the test runner's log, and from its report once that is written.
import { tes } from "./tes.js";

export const COMPLIANCE = "sh compliance.sh";

const REPORT = "/home/user/compliance-report.json", LOG = "/tmp/compliance.log";
// What it reads of the machine: whether the tests are running, what each is for, what the
// log says of them, and the report, unless it is the one that was read last
const reading = (known) => `cd /opt/compliance/tests || exit 1
pgrep -f '[c]ompliance_suite.cli' > /dev/null && echo running
echo @@; grep -H '^description:' *.yml
echo @@; grep -E 'Provided server|Initiating Test-|Compliance Test-' ${LOG} 2> /dev/null | sed 's/\x1b\[[0-9;]*m//g'
echo @@; stat -c %Y ${LOG} 2> /dev/null || echo 0
echo @@; at=$(stat -c %Y ${REPORT} 2> /dev/null || echo 0); echo $at
echo @@; [ $at = 0 ] || [ $at = ${known} ] || cat ${REPORT}`;

const GROUPS = [["service_info", "Service info"], ["create_task", "Create tasks"], ["get_task", "Get a task"], ["list_tasks", "List tasks"], ["filter_task", "Filter tasks"], ["cancel_task", "Cancel tasks"], ["", "Other"]];
const groupOf = (name) => GROUPS.find(([start]) => name.startsWith(start))[1];
const nameOf = (path) => path.replace(/^.*\//, "").replace(/\.yml$/, "");
const about = (text) => text.trim().replace(/^Job to (\w)/, (_, first) => first.toUpperCase()).replace(" a new TES Task", " a task").replace(/\bTES Task\b/, "task").replace(/\bTES tasks\b/, "tasks");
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
    return { name: nameOf(file), about: about(text) };
  });
  const state = {}; // by the test's name: running, PASS, FAIL or SKIP
  for (const [, name] of log.matchAll(/Initiating Test-\d+ for (\S+)/g)) state[nameOf(name)] = "running";
  for (const [, name, how] of log.matchAll(/Compliance Test-\d+ for (\S+) (successful|failed)/g)) state[nameOf(name)] = how === "failed" ? "FAIL" : "PASS";
  const [, server, version] = /Provided server: (\S+) version: (\S+)/.exec(log) ?? [];
  return { running: running.includes("running"), tests, state, server, version, logAt: Number(logAt), reportAt: Number(reportAt), report: report?.trim() };
}

// The report's tests, with their checks. A test's end is written as its start, so how
// long it took is until the next one starts.
function results({ phases }) {
  return phases.map((phase, i) => ({
    name: nameOf(phase.phase_name),
    about: about(phase.phase_description),
    status: phase.tests.length ? phase.status : "SKIP",
    seconds: phases[i + 1] ? (Date.parse(phases[i + 1].start_time) - Date.parse(phase.start_time)) / 1000 : 0,
    steps: phase.tests,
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

function checks(steps) {
  return steps.flatMap((step) => {
    const list = make("ul", "checks");
    for (const { status, message, case_name, log_messages = [] } of step.cases) {
      const item = make("li", "", mark(status), make("span", "", message || case_name));
      const log = log_messages.filter((line) => line && line !== "No logs for success").join("\n");
      if (status !== "PASS" && log) item.lastChild.append(make("pre", "", log));
      list.append(item);
    }
    return [make("h3", "", step.test_description || step.test_name), list];
  });
}

// `run` starts the tests in the terminal. Returns `asked`, for when something else did,
// and `look`, which reads the machine again: `exec` runs a command there.
export function setUpCompliance(box, run) {
  const title = make("b", "compliance-title"), note = make("p", "hint"), bar = make("progress");
  const again = make("button", "primary", icon("player-play"), make("span")), save = make("button", "", icon("download"), "Report");
  const list = make("div", "compliance-tests");
  title.setAttribute("role", "status");
  bar.setAttribute("aria-label", "Tests finished");
  again.type = save.type = "button";
  save.title = "Download the report (JSON)";
  box.append(make("div", "compliance-head", make("div", "", title, note), make("div", "compliance-buttons", again, save)), bar, list);

  let report = null, text = "", at = 0, waiting = false, idle = 0, drawn = "";
  again.onclick = () => run(COMPLIANCE);
  save.onclick = () => {
    const url = URL.createObjectURL(new Blob([text], { type: "application/json" }));
    Object.assign(document.createElement("a"), { href: url, download: "compliance-report.json" }).click();
    setTimeout(() => URL.revokeObjectURL(url), 10_000);
  };

  const show = ({ said, more = "", tests, busy = false, whole = false }) => {
    box.dataset.ran = tests.length ? "yes" : "no"; // nothing yet: the head sits in the middle
    title.textContent = said;
    note.textContent = more;
    again.disabled = busy;
    again.lastChild.textContent = busy ? "Running" : whole || tests.some((t) => t.status) ? "Run again" : "Run the tests";
    save.hidden = !whole;
    bar.hidden = !busy;
    bar.max = tests.length || 1;
    bar.value = tests.filter((t) => t.status && t.status !== "running").length;
    const now = JSON.stringify([whole && at, tests.map((t) => t.status)]);
    if (now === drawn) return;
    drawn = now;
    const groups = Map.groupBy(tests, (t) => groupOf(t.name)), rows = [];
    for (const [, group] of GROUPS) {
      if (!groups.has(group)) continue;
      rows.push(make("h3", "", group));
      for (const test of groups.get(group)) {
        const line = [mark(test.status), make("b", "", test.about)];
        if (!test.steps) {
          rows.push(make("div", "task compliance-test", ...line));
          continue;
        }
        const count = test.steps.reduce((n, step) => n + step.cases.length, 0);
        const row = make("details", "task compliance-test", make("summary", "", ...line,
          make("span", "task-time", `${plural(count, "check")}${test.seconds >= 1 ? `, ${test.seconds} s` : ""}`)));
        row.open = test.status === "FAIL" && tests.filter((t) => t.status === "FAIL").length === 1;
        // filled in when it is opened, as there are close to 200
        const fill = () => row.open && row.children.length === 1 && row.append(make("div", "task-body", ...checks(test.steps)));
        row.ontoggle = fill;
        fill();
        rows.push(row);
      }
    }
    list.replaceChildren(...rows);
  };
  const nothing = (said = "Not run yet") => show({ said, more: "They take about a minute, in the terminal.", tests: [] });
  nothing();

  return {
    asked() {
      waiting = true;
      idle = 0;
      show({ said: "Starting the tests…", more: "They start once the terminal is free.", tests: [], busy: true });
    },
    async look(exec, terminalBusy) {
      const now = parse(await exec(reading(at)));
      if (now.report) {
        text = now.report;
        report = JSON.parse(text);
      }
      at = now.reportAt;
      if (!at) report = null; // deleted
      // the log is a test ahead of the report until the last one is over
      const over = now.tests.length > 0 && now.tests.every(({ name }) => now.state[name] && now.state[name] !== "running");
      if (now.running) waiting = false;
      else if (waiting && (terminalBusy || idle++ < 3)) return;
      waiting = false;
      const where = (server) => (server && server.replace(/\/$/, "") !== tes.endpoint ? server : `${tes.name}, the server in this tab`);
      const version = now.version ? `TES ${now.version}` : "";
      if (now.running) {
        const tests = now.tests.map((t) => ({ ...t, status: now.state[t.name] })), done = tests.filter((t) => t.status && t.status !== "running").length;
        const failed = tests.filter((t) => t.status === "FAIL").length;
        show({ said: !Object.keys(now.state).length ? "Starting the tests…" : `${done} of ${plural(tests.length, "test")} finished${failed ? `, ${failed} failed` : ""}`, more: [version, where(now.server)].filter(Boolean).join(" · "), tests, busy: true });
      } else if (now.logAt && !over && now.logAt > at) {
        show({ said: "Stopped before the end", more: "The tests did not all run.", tests: now.tests.map((t) => ({ ...t, status: now.state[t.name] === "running" ? "stopped" : now.state[t.name] })) });
      } else if (report) {
        const tests = results(report), passed = tests.filter((t) => t.status === "PASS").length, skipped = tests.filter((t) => t.status === "SKIP").length;
        const { summary, phases } = report, count = summary.passed + summary.failed;
        const seconds = (Date.parse(phases.at(-1).end_time) - Date.parse(phases[0].start_time)) / 1000;
        show({
          said: `${passed} of ${plural(tests.length - skipped, "test")} passed`, whole: true, tests,
          more: [summary.failed ? `${summary.passed} of ${count} checks passed` : plural(count, "check"), version, where(report.platform_name), `${seconds}\u00a0s`].filter(Boolean).join(" · "),
        });
      } else nothing();
    },
  };
}
