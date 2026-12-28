# nf-ga4gh in the browser (prototype)

A demo of nf-ga4gh that runs entirely in a browser tab: a Linux machine in
WebAssembly ([unkernel](https://github.com/pithings/unkernel)) with Nextflow,
the nf-ga4gh plugin and [Funnel](https://github.com/calypr/funnel)
as the TES server. Nextflow sends each task to Funnel over the TES API, and
Funnel runs it on the same machine. A small DRS server, `drs-lite`, serves
files on the machine as GA4GH DRS objects, for `drs.nf` to read and publish
(see "DRS" below). Nothing is sent over the network.

The machine is built once, warmed up and saved as a snapshot. A page
downloads the snapshot and restores it in a few seconds, so visitors don't
wait for packages to install or Java to start. The snapshot even holds a
running, warmed-up Nextflow JVM, so `nextflow run hello.nf` takes 3–4 s
instead of 45 s (see "Keeping Nextflow warm" below).

![How the demo runs drs.nf over the GA4GH APIs: nf-ga4gh gets the input from drs-lite over DRS, submits the task to Funnel over TES and polls it until it is done; Funnel runs the task, which writes its output to the work directory; Nextflow publishes the result to a folder that drs-lite serves; all of it in a browser tab, in unkernel.wasm](architecture.svg)

This is a prototype, so there are three things to know:
- Tasks run directly on the machine, not in containers, so a process's
  `container` setting is ignored.
- The guest has no network.
- The visitor works as the guest's ordinary account, `user`. Funnel runs
  as root, because the Docker stand-in needs it.

> [!IMPORTANT]
> **Don't enter real passwords, keys or tokens.** The demo doesn't need any,
> and they could end up in logs or in a diagram you export.
>
> **The machine has no network access,** so `s3://`, `https://` and outside
> `drs://` files won't load. Try the sample files in `~/drs` instead.

The demo needs nf-ga4gh 1.6.2 or later. Before that, about one run in four
hung on the emulated machine with Nextflow's ANSI progress display on (the
default in a terminal). The cause was a lock-order deadlock between that
display and nf-ga4gh's logging, which could also happen on ordinary machines.

## Contents

| File | What it is |
| --- | --- |
| `fetch-assets.sh` | Gathers the inputs into `assets/`: Nextflow's jar, the nf-ga4gh plugin (built from this checkout), and Funnel for linux/arm64 |
| `build.mjs` | Builds the machine in unkernel, warms it up and saves `out/root.erofs` (its disk), `out/demo.snap.zst` and `out/demo.json` |
| `versions.mjs` | Reads the Nextflow, Funnel and nf-ga4gh versions from `assets/`, and the commit being built, for the page's About dialog (`node versions.mjs` prints them) |
| `run.mjs` | Restores the saved machine in Node, as a visitor's browser would, and runs a command in it (by default `nextflow run hello.nf`), or with `--examples`, all of the examples, and notes what they read of the disk in `out/reads.json` |
| `site.mjs` | Assembles the page into `out/site/`, with the snapshot in zstd-compressed parts and the disk in the order it is read |
| `web/disk.js`, `web/steady.js` | How the page reads the machine's disk in few requests, and goes on when a download fails |
| `preview.mjs` | Shows the page as you edit it, with the published site's machine instead of one you build |
| `web/guide.md`, `guide.mjs` | The words of the guide that opens with the page, and what turns them into HTML |
| `web/tes.js`, `web/task-list.js` | Which TES server the machine has (from `demo.json`, which `build.mjs` writes), and the list of its tasks, for any server |
| `web/share.js` | Links to the page as it is set up: reads them, and makes them |
| `web/sheet.js` | Lets phones drag the guide and the examples down to close them |
| `pictures.mjs` | Draws the icon, and the pictures that links to the pages show, into `web/` |
| `architecture.py` | Draws `architecture.svg`, the diagram above, and `web/diagram.json`, the same diagram laid out for each part that can be expanded in the page (`python3 architecture.py` writes both) |
| `serve.mjs` | Serves `out/site/` locally with the headers the page needs |
| `web/` | The page: a terminal on the machine and Funnel's web dashboard beside it |
| `web/matrix/` | A page of its own, `matrix/` on the site: which TES servers work with which storage, compute and databases. Its data is in `matrix.js`, read by hand from each project's code |
| `hello.nf`, `tes.config` | The demo workflow, and the TES and DRS settings in the machine's Nextflow config |
| `examples/hello.wdl`, `sprocket.toml` | The same workflow in WDL, and the settings with which [Sprocket](https://sprocket.bio) sends it to the TES server |
| `drs.nf`, `drs/` | The DRS workflow; `drs-lite`, the demo's DRS server (Go, standard library only; see [`drs/README.md`](drs/README.md) to run it on its own); and its first object, `drs/inputs/sequences.fa` |
| `examples/` | More to run: `scatter.nf`, `pipeline.nf`, `retry.nf`, `tes.sh`, which sends a TES task with `curl`, `py-tes.py`, which does it from Python with [py-tes](https://github.com/ohsu-comp-bio/py-tes), and `compliance.sh`, which runs GA4GH's [OpenAPI test runner](https://github.com/ga4gh/openapi-test-runner) against Funnel. The page's menu of them is in `web/examples.js` |
| `compliance/requirements.txt` | The Python packages of the OpenAPI test runner, and py-tes, at fixed versions |
| `nextflow-slim` | Starts Nextflow straight from its jar (see below) |
| `nextflow-java-args` | The `--add-opens` flags that Nextflow's own launcher gives Java |
| `nfwarm/` | The warm Nextflow JVM kept in the snapshot: `Server.java`, the script that starts it, and the client that `nextflow run` uses |
| `prompt.sh` | The shell's prompt, in the look of Oh My Zsh's robbyrussell theme, and a `cat` that colours files with [bat](https://github.com/sharkdp/bat) |
| `nocontainer` | A stand-in for `docker` that Funnel uses to run each task |
| `funnel/funnel.yaml` | Funnel's config for the demo |

## Changing the page

For its words, style and layout you need only Node 24.20 or newer:

```sh
cd demo
npm ci && node preview.mjs   # then open http://localhost:8080/
```

It downloads the machine from the published site (about 50 MiB, kept in `out/`
for the next time), and shows the files in `web/` as they are: edit one, and
reload. The guide's words are in `web/guide.md`, the matrix's in
`web/matrix/matrix.js`, and the examples' in `web/examples.js`. What is in the
machine itself, such as an example's code, changes only with a build:

## Building and trying it

You need Node 24.20 or newer, curl, git, Go 1.27 or newer, and Java 17 or
newer to run Gradle. The plugin itself compiles with a Java 21 toolchain:
Gradle looks for an installed JDK 21 (on macOS, `brew install --cask
temurin@21`) and fails with "Cannot find a Java installation … matching
{languageVersion=21}" when there is none.

```sh
cd demo
npm ci &&
./fetch-assets.sh &&  # about 2 minutes, the first time
node build.mjs &&     # 7 to 11 minutes, 4 to 7 the next time
node run.mjs --examples &&  # check every example, and note what they read: 2 minutes
node site.mjs &&      # assemble the page in out/site, a minute or two
node serve.mjs        # then open http://localhost:8080/
```

Each step needs the one before it, so stop at the first that fails: an
error from `fetch-assets.sh` (such as Gradle's) is the one to fix.

The page fills the window: the terminal on the left, Funnel's dashboard on
the right, and the controls over the top of the terminal. While the machine
downloads and starts, an animation has the terminal's place (`web/loading.js`),
over a pill that rises into place, fills up and goes back down. Then:

- **Run hello.nf** and **List TES tasks** type a command into the terminal;
  **Stop** sends Ctrl-C.
- **Examples** has every example in the machine's home folder, to run, or to
  read on the page (`web/code.js` colours it).
  To add one, put the file in `examples/`, and what to run and what it should
  print in `web/examples.js`. `node run.mjs --examples` then checks it too, as
  `demo.yml` does before it publishes anything. A new file needs a new machine
  (`node build.mjs`).
- The panel beside the terminal has three tabs: **TES tasks** (a list
  from the TES API, or Funnel's dashboard), **DRS objects** (what `drs-lite` serves, with a count) and
  **Diagram**: the last `nextflow run`, of any workflow (or one of the nine before it, from
  a list, as Nextflow keeps their logs), played as it goes on
  the guide's diagram and timeline, with its own names, tasks, files and DRS
  objects, and a list of its steps (`web/live.js`). What it shows comes from
  Nextflow's log, Funnel's TES API and `drs-lite`; it is read only while the tab
  is open. Before the first run, it offers the workflows among the examples.
  Its download button saves the run as an animated SVG, for a README, or a GIF
  (`web/export.js`). The names it puts in place of those of `drs.nf` are in
  `TEXTS` in `web/live.js`; `site.mjs` fails if `architecture.py` has a new one
  that isn't.
- A short guide opens with the page (until it has been closed once in that
  browser), and the info button opens it again. **How it
  works** has the diagram above, in which selecting a part expands it
  (`web/diagram.js`), and a tour of the run on it, step by step, with a
  timeline (`web/tour.js`). Under it, **Run hello.nf** and **Run drs.nf** close
  the guide and run their command, at once or as soon as the machine has
  started, and links open the panel's views and the examples. Esc or a click outside the guide
  closes it.
- Commands from the buttons and the guide are typed only at the shell's
  prompt: one clicked while another runs waits for it to finish.
- `exit` or Ctrl-D starts a new shell in the same terminal; the machine,
  Funnel and the files stay as they are. If shells keep ending as they
  start, the page stops and waits for Enter.
- The A− and A+ buttons change the terminal's text size, from 15 px to
  start with, 14 on phones (8 to 28).
- The sun and moon button switches between the light theme (the default),
  after the Seqera site (its colours and shapes, but no logos and no web
  fonts), and a dark one.
- The panel button, or the panel's own ×, hides the dashboard and gives the
  terminal the whole window. Drag the line between them (or focus it and use
  the arrow keys) to resize the panel; double-click it to reset.
- Links in the terminal open in a new tab, and the dashboard has a button to
  open it in a tab of its own.

- **Copy a link to this view**, the button among the others and a link in the guide,
  copies a link to the page as it is set up (`web/share.js`): `?tab=live`, `drs` or
  `tes`, `tasks=list`, `panel=hidden` or its part of the width in percent,
  `theme=dark` and `font=18`. Add `run=` with the file of one of the examples, and it
  runs once the machine has started. The link has only what differs from a first visit. It counts for
  the visit it opens, and what is changed after that is remembered as ever.

The page remembers the text size, the theme, the panel's width and whether
it is hidden.
The icons are [Tabler](https://tabler.io/icons)'s (MIT), from the
`@tabler/icons` package: `site.mjs` writes the ones the page uses to
`icons.svg`.

The machine has `curl` and `jq`, to try the TES API by hand
(`curl -s localhost:8000/v1/tasks | jq`), and `tmux`, to split the terminal
(`tmux`, then Ctrl-b % or Ctrl-b ").

Funnel's dashboard is Funnel's own, served by Funnel in the
machine: the tasks Nextflow sent it, and each task's details and logs. A
service worker, `web/sw.js`, answers the dashboard's paths (`/tasks`,
`/static/`, `/v1/`) by asking the page to fetch them from Funnel with
`vm.fetch`, so the dashboard still loads nothing from elsewhere: the worker
drops its Google Fonts links. The page reloads the dashboard when a task
changes state, since the dashboard does not refresh itself. Where service
workers are not available (Firefox in a private window, for one), a table of
`GET /v1/tasks` stands in.

Funnel's dashboard expects to be at the root of its site. Where the page is
under a path, such as `/nf-ga4gh/` on GitHub Pages, the dashboard opens at
`/nf-ga4gh/tasks`, and the worker adds a short script to it that hides the
`/nf-ga4gh` from the dashboard's router (`underBase` in `web/sw.js`).
Reloading, Back and Forward, and links opened in a new tab work there too.

`build.mjs`, `run.mjs` and `site.mjs` take `--out DIR`, so variants can sit
side by side, for example `node build.mjs --cpus 1 --out out-1cpu`.

Behind a proxy that intercepts TLS, give `build.mjs` the proxy's
certificate authority so the machine can install packages:
`node build.mjs --ca proxy-ca.pem`.

`run.mjs` takes any command, for example
`node run.mjs sh -c 'wget -qO- localhost:8000/v1/tasks'`.

## DRS

`drs-lite` (`drs/main.go`) serves every file under `/home/user/drs` as a
DRS 1.4 object, at `drs://localhost:5000/<path under ~/drs>`:

- `GET /ga4gh/drs/v1/objects/{id}`: the object, with its size, times,
  SHA-256 and two access methods: `https`, whose URL comes from
  `GET /ga4gh/drs/v1/objects/{id}/access/https` (the second hop nf-ga4gh
  takes), and `file`, a `file://` URL for a client on the same machine.
- `GET /data/{id}`: the bytes. The access URL points here.
- `GET /ga4gh/drs/v1/objects`: every object. DRS 1.4 has no such endpoint:
  it is for the page's DRS objects tab.
- `GET /ga4gh/drs/v1/service-info`.

There is no authentication and no upload API: a file written under `~/drs`
is an object at once. `drs.nf` reads `drs://localhost:5000/inputs/sequences.fa`,
works out each sequence's GC content in a TES task, and publishes the
table to `~/drs/results`, which makes it a DRS object too. It is in the
page's guide and **Examples**; the panel's **DRS objects** tab lists the
objects, and clicking one fetches it with `curl`.

How the input reaches the task: nf-ga4gh resolves the `drs://` URI (the
object, then its access URL, over plain HTTP: `drs.metadataScheme = 'http'`
in `tes.config`), Nextflow copies the object into the work directory as a
"foreign file", and Funnel gets an ordinary local path. Funnel has no DRS
support of its own, so it never sees the `drs://` URI.

Why not an existing DRS server: the plugin's CI uses
[Syfon](https://github.com/calypr/syfon) with MinIO. Syfon is written in Go
and has arm64 Alpine builds, but it needs SQLite through cgo, is about
80 MB, and its downloads go through S3 (MinIO, another server) or local
paths that nf-ga4gh can't open yet. Python servers (drs-filer, Gen3's
indexd) and the Java GA4GH starter kit would each add a runtime and a
database. `drs-lite` is a 5.5 MB static binary, about 2.4 MiB of the page's
download.

## How the machine is kept small

Installed files live in the guest's memory, so they end up in the snapshot.
The build trims each part of the machine:

- **Java.** A runtime made with `jlink` holds only the 18 modules Nextflow
  uses, plus a CDS archive. It is 83 MB, against about 200 MB for Alpine's
  JRE. Its class files are stored uncompressed (see below), and the CDS
  archive for heaps over 32 GB is left out.
- **Nextflow.** `nextflow-slim` starts the jar directly. This drops the
  38 MB launcher and the extra JVM that the launcher starts. It also exports
  what the launcher would otherwise set (`NXF_PLUGINS_MODE=prod`,
  `NXF_PLUGINS_DIR`); without those, Nextflow refuses to load plugins. It
  runs Nextflow offline, with a CDS archive that its first run writes. The
  jar is stored uncompressed (see below).
- **Funnel.** The release's source, built without debugging symbols (83 MB).
  Starting it reads half of that, mostly for the cloud and HPC backends, which
  the demo doesn't use. So before the snapshot is taken, the build has the kernel
  let go of what Funnel read (`memory.reclaim` of its cgroup), and what is needed
  again comes from the disk. The snapshot is 5 MiB bigger than with a Funnel
  without those backends, which took a patch of our own.
- **System.** `bash` is added to Alpine, because Nextflow's task scripts
  need it, and `curl`, `jq` and `tmux` for visitors (2.4 MiB of the
  download). BusyBox's `unshare` and `mount` are enough for `nocontainer`.

These are the measurements from 18 December 2026: 4 CPUs and 2 GiB of guest
memory, on a 4-core cloud machine. The browser figures are from headless
Chromium, with the page served locally.

| | First image | This build |
| --- | --- | --- |
| Installed files (in guest memory) | 395 MB | 185 MB |
| Snapshot, raw | 584 MiB | 347 MiB |
| Snapshot, zstd -19 | 140 MiB | 100 MiB |
| Snapshot, gzip (what the page downloads) | 177 MiB | 114 MiB |
| Restore, in Node | 1.5 s | 1.2 s |
| `nextflow run hello.nf` after a restore, in Node | 87 s | 40 s |
| The same in the browser (three runs) | — | 44–48 s |

The first image used Alpine's OpenJDK 21 JRE, the official Nextflow
launcher, the Funnel v0.11.8 release binary, coreutils and util-linux.

## Keeping Nextflow warm

The snapshot saves the machine's whole memory, so a JVM that is running when
it is taken comes back warm: its classes loaded and its hot code compiled.
In a cold run in the emulator, 94% of the CPU goes to the JVM warming up:
Groovy's bootstrap, compiling the config files and the script, and the JIT
compiler. Funnel and the task itself take about 2%.

So the build starts `nfwarm-server` in the visitor's home after one
cold run of drs.nf. It runs hello.nf and drs.nf four times each in-process (the
commands are given as `run hello.nf --and run drs.nf`), then waits on a fifo.
Warming drs.nf too loads the DRS classes: its first run takes about 5.5 s
instead of 9, for 2.1 MiB more download. A
`nextflow run` started in the home folder hands the server its arguments and
environment, and two fifos for its output. The server runs Nextflow's
`Launcher` in-process and returns the exit status. Nextflow can run
repeatedly in one JVM: each run sets up its own session, logger and plugin
manager.

- **Terminal output.** The ANSI progress display works: the client sets
  `NXF_ANSI_LOG` and the width when its output is a terminal, and the server
  runs with `jansi.passthrough`.
- **Ctrl-C.** The client asks the server to abort the session, which kills
  the run's tasks as Nextflow does on its own.
- **Other commands.** `info`, `-version`, `-v`, `help`, `config`, `log`
  and `list` go to the warm JVM too: 0.2–1.4 s, against 12 s or more in a
  JVM of their own.
- **Fallback.** Runs started in another folder, any other command, a second
  run while one is in progress, and `NXF_WARM=false` all start a JVM as
  before.
- **Plugins.** Left to itself, Nextflow sets up its plugin system at the
  start of each run and stops it at the end, so each run would load
  nf-ga4gh's classes afresh, in a new class loader, and run them cold. The
  server swaps Nextflow's plugin facade for one that is set up once and never
  stopped (starting a started plugin does nothing, and executors are new
  objects in each run). The build's tidy-up keeps `.nextflow/plr/`, where
  that plugin manager links the plugin.
- **Signals.** Each Nextflow run installs INT and TERM handlers for its own
  session, and they outlive it. The server puts its own back after each run,
  so it still stops on TERM.
- **Memory.** The server uses the serial collector with a small young
  generation, about 25 MB less than G1. Most of what remains (about 160 MB)
  is the warm state itself: 53 MB of live heap, mostly Groovy's caches, plus
  class metadata and compiled code. Before the snapshot, the server collects
  with no free heap allowed, so the old generation hands the pages above its
  live objects back to the kernel (the snapshot leaves out free pages), and
  then fills the young generation with fresh, zeroed arrays, so the dead
  objects there don't end up in the snapshot either.
- **Caveats.** The JVM's working directory can't change, which is why runs
  elsewhere start cold. Every visitor's first run gets the same run name,
  because the random generator is in the snapshot too.

`tes.config` also polls Funnel every 250 ms rather than every second, which
saves about 0.7 s a run, and the page refreshes its task table every second.

Measured on 19 December 2026, on the same machine as below:

| | Cold JVM | Warm JVM | Warm JVM, serial GC, 250 ms polls |
| --- | --- | --- | --- |
| Snapshot, raw | 347 MiB | 509 MiB | 494 MiB |
| Snapshot, zstd -19 | 100 MiB | 133 MiB | 130 MiB |
| Snapshot, gzip (what the page downloads) | 114 MiB | 157 MiB | 153 MiB |
| Restore, in Node | 1.2 s | 1.9 s | 1.9 s |
| `nextflow run hello.nf`, in Node | 41.8 s | 8.5 s, then 6.3–7.4 s | 5.1–6.5 s |
| The same in the browser | 44–48 s | 8.1 s, then 7.1 s | 6.1–7.1 s |

`NXF_WARM=false nextflow run hello.nf` in the tuned build takes 42.8 s, as
before.

The TES client warm-up in #44, which isn't included here, would make this a
little faster: the plugin gets its HTTP client ready while Nextflow prepares
the tasks, which halves the time from launching the first task to Funnel
creating both. Measured with it, that time falls from 1.1–1.3 s to
0.53–0.66 s in a warm run, and a whole run takes 4.1–5.9 s in Node and
6.0–7.1 s in the browser. A cold run takes 38.5 s, and the page downloads
152 MiB. The one-CPU figures further down were measured before the warm JVM.

## Shrinking the download

The snapshot is compressed as a whole, so files that are already compressed
cost the most. The build now:

- stores Nextflow's jar and the Java runtime's class files uncompressed:
  zstd does far better on class files than on what zip has already deflated
  (the jar goes from 33 MiB to 18 MiB of download, the runtime's classes from
  26 MiB to 13 MiB). They take 82 MB more of the guest's memory.
- leaves out the CDS archives that the warm JVM doesn't use: Nextflow's
  (written by the cold run, it served only runs without the warm JVM)
  and the Java runtime's archive for heaps over 32 GB. 10 MiB.
- zeroes the warm JVM's young generation before the snapshot, and gives back
  the free end of its old generation. 3 MiB, and another 1.5 MiB.

And the page downloads zstd, not gzip. Browsers can't decompress zstd
themselves, so the page brings fzstd (24 KB of JavaScript). `site.mjs`
compresses the snapshot in 16 MiB pieces, and packs them into four files; the page
downloads those at once and decompresses each piece in a Web Worker as soon as it
arrives, so decompressing overlaps the download. The workers are given
all of their code as a blob, since WebKit (every browser on iPhones) blocks a
worker's own imports on a page isolated by a service worker. (fzstd's streaming decoder
was three times slower, and so was giving it an output buffer.)

Measured on 19 December 2026, as above; "page ready" is headless Chromium
with its network throttled to 100 Mbit/s and 20 ms latency.

| | Before | Now |
| --- | --- | --- |
| Snapshot, raw | 488 MiB | 538 MiB |
| Snapshot, zstd -19 | 129 MiB | 89 MiB |
| What the page downloads | 152 MiB (gzip) | 89 MiB (zstd) |
| Page ready, at 100 Mbit/s | 17.3 s | 11.0 s |
| Page ready, served locally | 2 s | 3 s |
| `nextflow run hello.nf`, in Node | 4.1–5.9 s | 3.9–7.3 s |
| The same in the browser | 6.0–7.1 s | 6.1–8.1 s |
| `NXF_WARM=false nextflow run hello.nf` | 38.5 s | 58 s the first time (it writes the CDS archive), then 36 s |

## Keeping the plugin loaded

With the plugin system kept across runs (see "Plugins" above) and four
warm-up runs instead of two, so the JIT compiler has seen the plugin's code
more often:

| | Before | Now |
| --- | --- | --- |
| Snapshot, zstd -19 (what the page downloads) | 89 MiB | 88 MiB |
| `nextflow run hello.nf`, in Node | 3.9–7.3 s | 3.9 s, then 2.7–4.1 s |
| Launch to Funnel creating both tasks | 0.49–0.73 s | 0.32–0.50 s |
| The same run in the browser | 6.1–8.1 s | 4.8 s, 3.9 s, then 3.1 s |
| `NXF_WARM=false nextflow run hello.nf` | 58 s | 61 s |

The browser figures are from a page test that now checks every 100 ms rather
than every second; part of the gap between Node and the browser in earlier
tables was that coarser check.

## Using less memory

A phone's browser reloads a page that takes too much memory, on iPhones at
somewhere around 1.5 GB, and this page took 2 GB: the snapshot as downloaded,
unkernel's decoded copy, and the running machine. So:

- The snapshot stays in the 16 MiB pieces it was downloaded in
  (`snapshotFrom` in `web/main.js`), and unkernel copies them into the
  machine's memory one at a time, freeing each. unkernel itself takes a
  snapshot only as one buffer, so `patchUnkernel` in `site.mjs` changes two
  places in the site's copy of it. Both rely on the pinned version of
  unkernel and the layout of its snapshots: the build stops if the patches
  don't fit, and the page if the layout doesn't.
- The machine has 1 GiB of memory rather than 2; it uses about 430 MB.
- The machine's files (Java, Nextflow, Funnel) are on a disk of its own,
  `root.erofs`, not in its memory: `build.mjs` installs them in one machine,
  saves that one's files as an image, and starts a second one from it, which
  is the one that is saved. The page reads the image as it needs it, with
  Range requests: about 35 MiB with `hello.nf`. mkfs.erofs in Alpine can't
  write zstd, so it is compressed with lz4.
- On touch screens, unkernel's JIT is off. In JavaScriptCore it took 70 MB
  while `hello.nf` ran, to save 5% of the time.
- The build leaves out Java's GUI code, and from Nextflow's jar the plugin
  registry's client and an XML parser that nothing uses (see `build.mjs`).
- It compacts the guest's memory before the snapshot, which holds each 64 KiB
  block with a page in use.

Measured on 22 December 2026, in headless Chromium (the memory of the page's
process):

| | Before | Now |
| --- | --- | --- |
| Snapshot, raw | 546 MiB | 298 MiB |
| Snapshot, zstd -19 (what the page downloads) | 95 MiB | 51 MiB |
| The page's memory, at its peak | 2.0 GB | 0.6–0.7 GB |
| The page's memory, after `hello.nf` | 1.4 GB | 0.6 GB |

Most of what remains is the machine's own memory. Bun has JSPI, so it can run
the machine in JavaScriptCore, the engine of the browsers on iPhones: there the
machine takes 0.45 GB at its peak, while `hello.nf` runs (0.67 GB with the files
in memory and the JIT on).

GitHub Pages limits how many requests a network may make. So the snapshot's
pieces are in two files, and `site.mjs` makes the page two more: `index.html`,
with its styles, icons and small files in it (`web/files.js`), and one script,
which [esbuild](https://esbuild.github.io) bundles without minifying it.
`preview.mjs` serves `web/` as it is. The service worker (`web/sw.js`) keeps the
script, and the last page for when the site can't be reached or refuses.
unkernel's own file is kept as the snapshot is. Requests, on a server that does
as GitHub Pages does:

| | Before | Now |
| --- | --- | --- |
| First visit, until it is ready | 22 | 10 |
| First visit, to the end of `hello.nf` | 30 | 14 |
| First visit with one CPU, until it is ready | 18 | 7 |

"Performance and network", at the end of the guide, lists the requests of the
last hour, those that were refused, and how long the start took
(`web/stats.js`). The browser's own checks of `sw.js` aren't in it.

The browser keeps the snapshot's pieces (`openKept` in `web/main.js`), so only
the first visit after a new build downloads them.

It keeps what it reads of the disk too (`web/disk.js`). unkernel asks for the
disk 256 KiB or so at a time, all over it, which was over a hundred requests a
visit. So `site.mjs` puts the
pieces that the start and the examples read (`out/reads.json`) at the front of
the disk's file, in that order, and the page asks for 12 MiB of them at a time.
Requests for the disk, with Funnel v0.12.3:

| | Before | Now |
| --- | --- | --- |
| First visit, to the end of `hello.nf` | 62 (29 MiB) | 7 (44 MiB) |
| Second visit, the same | 61 (29 MiB) | 0 |

If the server says that it gets too many requests (429), the page says so, and
waits for as long as it is asked to, or longer each time.

## Phones

Up to 760 px wide, the page shows one view at a time, with tabs along the
bottom, and its commands in a row above them. On touch screens:

- Only a tap on the terminal opens the keyboard; the buttons don't. A row of
  keys that phones' keyboards lack (Esc, Tab, Ctrl, arrows) shows over it.
- xterm.js 6 doesn't scroll by touch, so `setUpTouchScroll` does.
- The dashboard loads when it is first looked at, which saves memory.
- Phones pause a page that is left for another app, and cut its connections.
  Downloads, those of the machine's disk included, go on from where they were
  when it is back (`web/steady.js`).

A browser that runs out of memory reloads the page, and would do so again and
again. So the page leaves a note in `localStorage` while the machine starts,
and one that finds such a note asks before it downloads anything again.

All browsers on iPhones use WebKit. WebKitGTK shows how it lays the page out,
but (as of 2.52) lacks JSPI, so the machine itself needs a real iPhone.

## Hosting the page

The page is static: `out/site` can go on any static host, with no server of
its own, at the root of a domain or under a path such as GitHub Pages'
`user.github.io/repo/`. Everything runs in the visitor's tab. These matter
when choosing a host:

- **Cross-origin isolation, for several CPUs.** A machine with several
  CPUs runs them in Web Workers. That needs the
  `Cross-Origin-Opener-Policy: same-origin` and
  `Cross-Origin-Embedder-Policy: require-corp` headers, as `serve.mjs` sends
  them. `site.mjs` writes them to `out/site/_headers` too, which Netlify and
  Cloudflare Pages read. Where the host can't set headers, as on GitHub
  Pages, the page's service worker (`web/sw.js`) adds them, as
  coi-serviceworker does: the page reloads itself once, on the first visit.
  `node serve.mjs --plain` serves the site without the headers, to try that.
  Some browsers have no service workers: private windows of some, and on
  iPhones the ones that apps such as LinkedIn open links in. There the page
  starts a second saved machine, with one CPU, which needs neither the
  headers nor the worker. `build.mjs` makes both, on the same disk, and
  `site.mjs` puts what the page needs to know of the second under `fallback` in
  `demo.json`. In Chromium, on a desktop:

  | | 4 CPUs, isolated | 1 CPU, no headers |
  | --- | --- | --- |
  | Snapshot, zstd -19 | 55.5 MiB | 51.8 MiB |
  | Start | about 5 s | about 5 s |
  | `nextflow run hello.nf` | 5–6 s | about 8 s |

  Without a service worker, there is the page's own list of tasks rather than
  Funnel's dashboard.
- **Range requests.** The machine's disk, `root.*.erofs` (153 MiB), is read in
  pieces.
- **The download size.** The snapshot is about 55 MiB, in zstd-compressed
  parts of about 11 MB or less (GitHub refuses files over 100 MB). Serve the
  `.zst` files as they are, without a `Content-Encoding` header: the page
  decompresses them itself. A first visit downloads all of it, so mind the
  host's bandwidth allowance: 1,000 first visits are about 100 GB.

### On GitHub Pages

`.github/workflows/demo.yml` builds the demo on every pull request that
changes it, and on pushes to `main` publishes it on GitHub Pages. To turn
publishing on, set **Settings → Pages → Source** to **GitHub Actions**. It can
also be run by hand from the Actions tab.

A full build takes about 14 minutes from nothing: it gathers the assets, builds
the machine, checks that every example runs, and assembles the site. With the
packages kept from an earlier build, it takes less. The machine is kept in the
repository's Actions cache, and used again until the plugin changes, or anything
in this folder but the page and the docs. A change to the page is then online in
a couple of minutes, and returning visitors keep the snapshot that their browser
has. GitHub drops caches that go unused for 7 days. To build a new machine
regardless, delete the `demo-machine-…` caches under **Actions → Caches** first.

A new machine takes less time when only its packages, Java and Nextflow are the
same: `build.mjs` keeps a disk with those (`out/base.erofs`), here and in the
Actions cache. It makes a new one when any of them changes, and in a new month,
for Alpine's updates. To get those sooner, delete the `demo-base-…` caches too
(or `out/base.erofs`).

The site is then at `https://nextflow-io.github.io/nf-ga4gh/`, or at a custom
domain set in the same settings, with a CNAME record at its DNS provider.
GitHub Pages has a soft bandwidth limit of 100 GB a month, about 1,000
first visits; past that, a host such as Cloudflare Pages suits it better.

A snapshot restores only with the same unkernel version, disk image, CPU
count and memory size it was saved with. `demo.json` records them, so
rebuild the snapshot after changing any of them.
