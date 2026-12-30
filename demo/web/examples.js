// The examples, for the page's Examples tab (setUpExamples in main.js) and for
// `node run.mjs --examples`, which runs every command here and looks for what it `prints`.
// `online`: it reads from a public site, so run.mjs leaves it out.
const NEXTFLOW = "Nextflow, with nf-ga4gh", REAL = "Real data, from public sites", CLIENTS = "The same server, other TES clients", MORE = "More with Nextflow", SERVER = "Test the server";
export const HOME = "/home/user";
export const EXAMPLES = [
  { file: "hello.nf", group: NEXTFLOW, about: "Two tasks, sent to a TES server over the GA4GH TES API.",
    run: { command: "nextflow run hello.nf", prints: /hello (wasm|linux) from a TES task[^]*hello (wasm|linux) from a TES task/ } },
  { file: "drs.nf", group: NEXTFLOW, about: "Reads a GA4GH DRS object and publishes a new one.",
    run: { command: "nextflow run drs.nf", prints: /published as drs:/ } },
  { file: "tcga.nf", group: REAL, client: "NCI's DRS server", online: true, about: "Compares the mutations of four lung tumours, from the National Cancer Institute's DRS server.",
    run: { command: "nextflow run tcga.nf", prints: /TCGA-55-8615 +- +G12C/ } },
  { file: "genome.nf", group: REAL, client: "GitHub", online: true, about: "Reads the genome of SARS-CoV-2 from a public link.",
    run: { command: "nextflow run genome.nf", prints: /29829 bases, [\d.]+% GC/ } },
  { file: "hello.wdl", group: CLIENTS, client: "Sprocket", project: "sprocket", about: "The two tasks of hello.nf as a WDL workflow, run by Sprocket.",
    run: { command: "sprocket run hello.wdl --target hello", prints: /hello wasm from a TES task, sent by Sprocket[^]*hello linux from a TES task, sent by Sprocket/ } },
  { file: "py-tes.py", group: CLIENTS, client: "py-tes", project: "py-tes", about: "A TES task sent with the py-tes library.",
    run: { command: "python3 py-tes.py", prints: /COMPLETE\s+hello from a TES task, sent with py-tes\s+TGTAATC/ } },
  { file: "tes.sh", group: CLIENTS, client: "curl", about: "A TES task sent by hand, to see what the API takes and returns.",
    run: { command: "sh tes.sh", prints: /COMPLETE\s+hello from a TES task, sent with curl/ } },
  { file: "scatter.nf", group: MORE, about: "Splits a DRS object, runs a task for each sequence side by side, and merges the results.",
    run: { command: "nextflow run scatter.nf", prints: /mixed\s+144/ },
    then: { label: "Resume", about: "Nothing has changed, so no task runs again.", command: "nextflow run scatter.nf -resume", prints: /Cached process > MERGE/ } },
  { file: "pipeline.nf", group: MORE, about: "Three steps in a row: make reads, drop the short ones, and report.",
    run: { command: "nextflow run pipeline.nf", prints: /of 200 reads kept/ },
    then: { label: "Resume with --min 60", about: "Only the last two steps run again.", command: "nextflow run pipeline.nf -resume --min 60", prints: /Cached process > READS[^]*of 200 reads kept/ } },
  { file: "retry.nf", group: MORE, about: "A task that fails on purpose, which Nextflow sends again with more memory.",
    run: { command: "nextflow run retry.nf", prints: /worked on attempt 2, with 128 MB/ } },
  { file: "compliance.sh", group: SERVER, client: "OpenAPI test runner", project: "runner", about: "GA4GH's own tests for TES servers, run against this one. About a minute. The results are in the TES tasks tab.",
    run: { command: "sh compliance.sh", prints: /\b(\d+) of \1 tests passed/ } },
];

// Puts them in the machine's home folder as it starts: they aren't saved in it, so that a
// change to one doesn't need a new machine. `files` is [name, text] of each.
export async function putExamples(exec, files) {
  const { exitCode, stderr } = await exec("sh", ["-c", `cd && awk 'BEGIN { RS = "\\001"; ORS = "" } $0 != "" { at = index($0, "\\n"); file = substr($0, 1, at - 1); print substr($0, at + 1) > file; close(file) }'`],
    { input: files.map(([name, text]) => `\x01${name}\n${text}`).join("") });
  if (exitCode) throw new Error(`the examples could not be put in the machine: ${stderr}`);
}
