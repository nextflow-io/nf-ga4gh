// The examples, for the page's Files tab (setUpExamples in main.js) and for
// `node run.mjs --examples`, which runs every command here and looks for what it `prints`.
// `online`: it reads from a public site, so run.mjs leaves it out.
// `fails`: it is meant to, as passport.nf is without a Passport.
// An example with no `group` is in the machine, and is not listed: the page has another
// place for it.
const START = "Start here", MORE = "More workflows", REAL = "With real data", CLIENTS = "Without Nextflow";
export const HOME = "/home/user";

// About how long each takes in a warm machine with four CPUs, in seconds, measured by
// f12/times.mjs. The page says so before a run, and counts up against it while one runs.
// One CPU is slower, and the first `nextflow run` of a visit unpacks its plugins.
// How long a command took here last time. The numbers above were measured in a warm
// machine with four CPUs on a fast line; a visitor's own machine and link are what
// matter to them, so each run is kept and used instead, newest of the last three.
const KEPT = "times";
const kept = () => {
  try {
    return JSON.parse(localStorage.getItem(KEPT)) ?? {};
  } catch {
    return {};
  }
};
export function remember(command, secs) {
  const all = kept();
  all[command] = [...(all[command] ?? []), Math.round(secs)].slice(-3);
  try {
    localStorage.setItem(KEPT, JSON.stringify(all));
  } catch { /* a browser that keeps nothing */ }
}
const mine = (command) => {
  const seen = kept()[command];
  return seen?.length ? [...seen].sort((a, b) => a - b)[Math.floor(seen.length / 2)] : undefined;
};

// "40s", "2.5 min": near enough for what someone waiting wants to know
export const aboutTime = (secs) => (secs < 60 ? `${Math.max(5, Math.round(secs / 5) * 5)}s` : `${Math.round(secs / 30) / 2} min`);

export const takesFor = (command) => mine(command)
  ?? EXAMPLES.find((e) => e.run?.command === command || e.then?.command === command)?.takes;
export const EXAMPLES = [
  { file: "hello.nf", group: START, about: "Two tasks, sent to a TES server over the GA4GH TES API.",
    takes: 5, run: { command: "nextflow run hello.nf", prints: /hello (wasm|linux) from a TES task[^]*hello (wasm|linux) from a TES task/ } },
  { file: "drs.nf", group: START, about: "Reads a GA4GH DRS object and publishes a new one.",
    takes: 5, run: { command: "nextflow run drs.nf", prints: /published as drs:/ } },
  { file: "scatter.nf", group: MORE, about: "Splits a DRS object, runs a task for each sequence side by side, and merges the results.",
    takes: 10, run: { command: "nextflow run scatter.nf", prints: /mixed\s+144/ },
    then: { label: "Resume", about: "Nothing has changed, so no task runs again.", command: "nextflow run scatter.nf -resume", prints: /Cached process > MERGE/ } },
  { file: "pipeline.nf", group: MORE, about: "Three steps in a row: make reads, drop the short ones, and report.",
    takes: 8, run: { command: "nextflow run pipeline.nf", prints: /of 200 reads kept/ },
    then: { label: "Resume with --min 60", about: "Only the last two steps run again.", command: "nextflow run pipeline.nf -resume --min 60", prints: /Cached process > READS[^]*of 200 reads kept/ } },
  { file: "retry.nf", group: MORE, about: "A task that fails on purpose, which Nextflow sends again with more memory.",
    run: { command: "nextflow run retry.nf", prints: /worked on attempt 2, with 128 MB/ } },
  { file: "passport.nf", group: MORE, about: "Reads a protected DRS object. The server refuses, until you have a GA4GH Passport.",
    run: { command: "nextflow run passport.nf", prints: /HTTP 401[^]*Refused, as it should be/, fails: true },
    then: { label: "Get a Passport and run", about: "The DRS server here also issues Passports. With one, the object opens.", command: "curl -s localhost:5000/passport > ~/.passport && nextflow run passport.nf", prints: /BRCA1 7 patients/ } },
  { file: "tcga.nf", group: REAL, client: "NCI's DRS server", online: true, about: "Compares the mutations of four lung tumours, from the National Cancer Institute's DRS server.",
    takes: 12, run: { command: "nextflow run tcga.nf", prints: /TCGA-55-8615 +- +G12C/ } },
  { file: "genome.nf", group: REAL, client: "GitHub", online: true, about: "Reads the genome of SARS-CoV-2 from a public link.",
    takes: 7, run: { command: "nextflow run genome.nf", prints: /29829 bases, [\d.]+% GC/ } },
  { file: "hello.wdl", group: CLIENTS, client: "Sprocket", project: "sprocket", about: "The two tasks of hello.nf as a WDL workflow, run by Sprocket.",
    takes: 2, run: { command: "sprocket run hello.wdl --target hello", prints: /hello wasm from a TES task, sent by Sprocket[^]*hello linux from a TES task, sent by Sprocket/ } },
  { file: "py-tes.py", group: CLIENTS, client: "py-tes", project: "py-tes", about: "A TES task sent with the py-tes library.",
    takes: 7, run: { command: "python3 py-tes.py", prints: /COMPLETE\s+hello from a TES task, sent with py-tes\s+TGTAATC/ } },
  { file: "tes.sh", group: CLIENTS, client: "curl", about: "A TES task sent by hand, to see what the API takes and returns.",
    takes: 1, run: { command: "sh tes.sh", prints: /COMPLETE\s+hello from a TES task, sent with curl/ } },
  { file: "compliance.sh", about: "GA4GH's own tests for TES servers, which TES tasks has under Compliance.",
    takes: 60, run: { command: "sh compliance.sh", prints: /\b(\d+) of \1 tests passed/ } },
];

export const LISTED = EXAMPLES.filter((e) => e.group);

// Puts them in the machine's home folder as it starts: they aren't saved in it, so that a
// change to one doesn't need a new machine. `files` is [name, text] of each.
export async function putExamples(exec, files) {
  const { exitCode, stderr } = await exec("sh", ["-c", `cd && awk 'BEGIN { RS = "\\001"; ORS = "" } $0 != "" { at = index($0, "\\n"); file = substr($0, 1, at - 1); print substr($0, at + 1) > file; close(file) }'`],
    { input: files.map(([name, text]) => `\x01${name}\n${text}`).join("") });
  if (exitCode) throw new Error(`the examples could not be put in the machine: ${stderr}`);
}
