# nf-ga4gh in the browser (prototype)

This demo runs [Nextflow](https://www.nextflow.io), the nf-ga4gh plugin and
[Funnel](https://github.com/calypr/funnel), a GA4GH TES server, in one browser
tab: <https://nextflow-io.github.io/nf-ga4gh/>. They run on a small Linux
machine in WebAssembly, made with [unkernel](https://github.com/pithings/unkernel).
Nextflow sends each task to Funnel over the TES API, and Funnel runs it on the
same machine. `drs-lite`, a small DRS server, has files for `drs.nf` to read.

The build starts the machine once, warms it up and saves it. The page downloads
the saved machine and starts it in a few seconds.

![How the demo runs a workflow over the GA4GH APIs: nf-ga4gh gets the input from drs-lite over DRS, submits the task to Funnel over TES and polls it until it is done; Funnel runs the task, which writes its output to the work directory; Nextflow publishes the result to a folder that drs-lite serves; all of it in a browser tab, in unkernel.wasm](architecture.svg)

Its limits:

- Tasks run directly on the machine, not in containers, so a process's
  `container` setting is ignored.
- The machine reaches only a few public data sites, over plain `http://`: the page asks
  them for it (`network` in `web/main.js`), so they must let web pages read them.
  `tcga.nf` reads four tumours' mutations from the National Cancer Institute's DRS server.
  Its storage doesn't let web pages in, so `web/sw.js` gets the file from the Genomic Data
  Commons, which has the same one. Everything else, such as `s3://` and `https://`, fails.
- Visitors work as an ordinary user. Funnel runs as root, because
  `nocontainer`, which stands in for Docker, needs it.
- It needs nf-ga4gh 1.6.2 or later. Earlier versions could deadlock with
  Nextflow's progress display, in about one run in four here.

> [!IMPORTANT]
> **Don't enter real passwords, keys or tokens.** The demo doesn't need any,
> and they could end up in logs or in a diagram you export.

## Credits

This demo is made possible by the following projects and teams:

| Project | Team | What it does here |
| --- | --- | --- |
| [Nextflow](https://github.com/nextflow-io/nextflow) | [nextflow-io](https://github.com/nextflow-io) | Runs the workflows |
| [Funnel](https://github.com/calypr/funnel) | [calypr](https://github.com/calypr) | The TES server, and its web dashboard |
| [unkernel](https://github.com/pithings/unkernel) | [pithings](https://github.com/pithings) | The Linux machine in WebAssembly |
| [Sprocket](https://github.com/stjude-rust-labs/sprocket) | [stjude-rust-labs](https://github.com/stjude-rust-labs) | Runs `hello.wdl` on the same TES server |
| [py-tes](https://github.com/ohsu-comp-bio/py-tes) | [ohsu-comp-bio](https://github.com/ohsu-comp-bio) | Sends a TES task from Python |
| [OpenAPI test runner](https://github.com/ga4gh/openapi-test-runner) | [ga4gh](https://github.com/ga4gh) | GA4GH's TES compliance tests |
| [xterm.js](https://xtermjs.org) | [xtermjs](https://github.com/xtermjs) | The terminal |
| [Alpine Linux](https://alpinelinux.org), [OpenJDK](https://openjdk.org), [bat](https://github.com/sharkdp/bat), [jq](https://jqlang.org), [tmux](https://github.com/tmux/tmux) |  | In the machine |
| [fzstd](https://github.com/101arrowz/fzstd), [Tabler Icons](https://tabler.io/icons) |  | In the page |

The page names them too, with their versions (`web/credits.js`). `drs-lite`, the
page and the build scripts were written for this demo.

## Changing the page

For the page's words, style and layout, you need only Node 24.20 or newer:

```sh
cd demo
npm ci && node preview.mjs   # then open http://localhost:8080/
```

This downloads the machine from the published site (about 55 MiB, and more as it
is used; `out/` keeps it) and serves `web/` as it is. Edit a file and reload.

| To change | Edit |
| --- | --- |
| The guide that opens with the page | `web/guide.md` |
| The examples, everywhere on the page | `web/examples.js`, and their code in `examples/` |
| The DRS servers | `web/drs.js` |
| The credits | `web/credits.js` |
| The versions of nf-ga4gh to pick from | `plugins.mjs`, and the menu in `web/plugin.js` |
| The comparison of TES servers, at `matrix/` | `web/matrix/matrix.js` |
| The diagram | `architecture.py`, which writes `architecture.svg` and `web/diagram.json` |
| The icon, and the picture that links show | `pictures.mjs` |

## Building the machine

A change to what is in the machine, such as a setting or a version, needs a build. For
that you need Node 24.20 or newer, curl, git, Python 3 with pip, Go 1.27 or newer,
Java 17 or newer for Gradle, and a JDK 21 for the plugin (on macOS,
`brew install --cask temurin@21`).

```sh
cd demo
npm ci &&
./fetch-assets.sh &&        # about 2 minutes, the first time
node build.mjs &&           # 6 to 10 minutes, 4 or 5 the next time; also makes the one-CPU machine
node run.mjs --examples &&  # check every example: 2 minutes
node site.mjs &&            # assemble the page in out/site: 1 or 2 minutes
node serve.mjs              # then open http://localhost:8080/
```

To check the page itself, once it is assembled:

```sh
npx playwright install --with-deps chromium &&
node clicks.mjs             # clicks every button and link, on a desktop, a phone and in a frame
```

It leaves a picture of every view in `out/shots`, which is worth a look after
anything that moves: a control standing where it should not is not an error, and
only a picture shows it.

Each step needs the one before it.

- `run.mjs` runs any command on the saved machine:
  `node run.mjs sh -c 'curl -s localhost:8000/v1/tasks'`.
- `--out DIR` keeps a build apart from the others. `build.mjs`, `run.mjs` and
  `site.mjs` take it.
- Behind a proxy that intercepts TLS, use `node build.mjs --ca proxy-ca.pem`.

**To add an example,** put its file in `examples/`, and what to run and what it should
print in `web/examples.js`. It needs no build, except for `hello.nf` and `drs.nf`, which warm
Nextflow up: the page puts them in the machine as it starts. `node run.mjs --examples`
checks it, as CI does.

### The files

| File | What it does |
| --- | --- |
| `fetch-assets.sh` | Gets or builds what goes into the machine, at fixed versions |
| `build.mjs` | Builds the machine, warms it up and saves it in `out/` |
| `versions.mjs` | Reads the versions of what was built, for the page |
| `run.mjs` | Runs commands or the examples on the saved machine, in Node |
| `site.mjs` | Assembles the page and the machine in `out/site/` |
| `plugins.mjs` | Gets the other releases of nf-ga4gh from Nextflow's registry |
| `guide.mjs` | Turns `web/guide.md` into HTML |
| `reuse.sh` | Lets a merge use the machine that its pull request built, in GitHub Actions |
| `preview.mjs`, `serve.mjs` | Serve the page while you edit it, and the assembled site |
| `clicks.mjs` | Clicks every button and link in a browser, and pictures every view |
| `web/` | The page. Each file starts with what it does |
| `hello.nf`, `drs.nf`, `examples/` | The examples |
| `tes.config`, `sprocket.toml`, `funnel/funnel.yaml` | The settings of Nextflow, Sprocket and Funnel |
| `drs/` | `drs-lite` and its first file |
| `nfwarm/`, `nextflow-slim`, `nextflow-java-args` | How `nextflow` starts in the machine |
| `nocontainer` | Runs Funnel's tasks in place of `docker` |
| `prompt.sh` | The shell's prompt, and a `cat` with colours |
| `compliance/requirements.txt` | The Python packages of the test runner, and py-tes |

## Using the page

- The terminal is a real shell, with `curl`, `jq` and `tmux`. `exit` starts a new
  one. Buttons type their commands at its prompt, and wait if something is running.
- **TES tasks** shows Funnel's own dashboard, or GA4GH's compliance tests (`web/compliance.js`):
  what each one sends, and how it went. They can be paused, between two tests, and stopped. A TES server without a dashboard gets a plain list
  of its tasks instead (`web/task-list.js`). **DRS objects** shows what `drs-lite` serves.
- **Diagram** draws the last `nextflow run`, or one of the nine before it, from
  Nextflow's log and the two servers' APIs. It can save the run as an animated SVG or
  a GIF.
- The round button at the terminal's foot has what runs, waits and has run, and the TES
  tasks that each command sent. A task opens in the dashboard.
- **Files** has a button to upload files, what the runs have made, and the examples, in
  groups that fold away. **Edit** changes an example there: the page saves it in the
  machine, and a reload puts it back. `compliance.sh` isn't listed: it is TES tasks' own.
- The share button copies a link to the page as it is set up: `tab=tes`, `drs`,
  `live` or `examples`, `tasks=compliance`, `panel=hidden` or its width in percent,
  `theme=light` and `font=18`. Add `run=hello.nf`, or another example's file, to run it
  once the machine has started.
- The page remembers the theme, the text size, the tab and the panel's width.

## Embedding the demo in another page

```html
<iframe
  src="https://nextflow-io.github.io/nf-ga4gh/"
  title="nf-ga4gh demo"
  loading="lazy"
  allow="clipboard-write; cross-origin-isolated"
  style="width: 100%; height: 640px; border: 0"
></iframe>
```

In a frame, the page is a guest (`web/embed.js`):

- It shows a **Start the demo** button, and downloads the machine only when that is pressed.
- It leaves the reader's place on the page, and the keyboard's focus, alone. The guide
  doesn't open by itself.
- A button opens the demo in its own tab, in place of the one that copies a link.

The settings of a link work here too (see [Using the page](#using-the-page)), and one more,
`start=auto`, which doesn't wait for the button. For example,
`?theme=light&tab=live&run=hello.nf` starts in the light theme, and runs `hello.nf` once
someone presses Start.

- **Size:** up to 760 px wide it has the phone's layout, with one view at a time; wider,
  the terminal and the panel are side by side. 600 px or more is a good height.
- **Speed:** in most pages the machine has one CPU, not four, and runs are slower. The
  page around the frame decides that: to have them all, it has to be cross-origin isolated
  itself (see [Browsers](#browsers)), and the demo has to come from a host that sends the
  headers, which GitHub Pages doesn't.
- If the frame has a `sandbox`, it needs `allow-scripts allow-same-origin allow-popups allow-forms`.
- If the page around it has a Content Security Policy, its `frame-src` needs
  `https://nextflow-io.github.io`.
- One demo to a page is best: each takes up to 0.7 GB of memory while it runs.

## Your own files

The Examples menu and the Files tab have a box to upload files with, in every browser,
on phones too: `nextflow run main.nf --input ~/files/reads.fq`. On a computer a second
button takes a whole folder. Each has its own button because a browser's picker takes
either files or a folder, not both.

They go to the machine in that tab, and nowhere else. `web/picked.js` serves the `File`s
that the browser gives it at `~/files`, where a write answers "Read-only file system", so
nothing in the demo can change or delete the visitor's own. Files can be added more than
once: a name that is taken gets a number (`image-2.jpg`), as an iPhone may call every photo
the same. The files are as they were when they were picked: if one changes on the disk, the
browser may refuse to read it until it is uploaded again.

**Results** are listed under them, each with a button to download it, or all in one zip
(`web/results.js`). They are the files in the home folder that weren't there when the
machine started, without the work folders and hidden files. The DRS objects tab has the same
button beside each of `drs-lite`'s objects.

Both say which task made a file, such as "Made by REPORT", with a link to the task in Funnel
and a Back button there. Under a result, that line unfolds into a tree of how it was made:
each input, whose name shows how the file starts, the task that wrote it, and so on, back to the files that no task made and where
Nextflow copied them from. The task is the latest one with an output of the same name and the
same bytes, so a file that was renamed or changed since has no such line.

A reload deletes the results, as it does everything else in the machine.

## DRS

`drs-lite` serves each file under `/home/user/drs` as a DRS 1.4 object, at
`drs://localhost:5000/<path>`. A file written there is an object at once. There is no
upload API. [`drs/README.md`](drs/README.md) has its endpoints,
and how to run it on its own.

For `drs.nf`, nf-ga4gh looks up the `drs://` URI, Nextflow copies the object into the
work directory, and Funnel gets an ordinary path. Funnel never sees the URI. The
result is published to `~/drs/results`, which makes it an object too.

Objects in `~/drs/controlled` need a [GA4GH Passport](https://ga4gh.github.io/data-security/ga4gh-passport).
`drs-lite` issues them too, to anyone who asks. `passport.nf` is refused without one.
`curl -s localhost:5000/passport > ~/.passport` gets one, which the machine's Nextflow
config (`tes.config`) gives to nf-ga4gh. It is valid for an hour. The visitor owns the
machine's files, so this shows how Passports work and protects nothing.

The plugin's CI tests use [Syfon](https://github.com/calypr/syfon), a full DRS server.
It is too big for this page: about 80 MB, and it needs S3 storage beside it for its
downloads. Other servers would each add a runtime and a database. `drs-lite` is 5.5 MB.

## How it starts fast and stays small

**Nextflow is already running.** Most of a cold run is Java warming up. So the build
starts Nextflow in a JVM (`nfwarm/`), runs `hello.nf` and `drs.nf` several times,
and saves the machine with it. `nextflow run` hands its arguments to that JVM.

- A JVM can't change its folder, so runs outside the home folder start cold. So does a
  second run while one is in progress, and any run with `NXF_WARM=false`.
- The plugin system stays loaded between runs. `.nextflow/plr/` has to stay for that.
- The menu under the terminal changes nf-ga4gh to another release, from 1.6.2 on: the
  newest five, as the registry has them when the site is assembled. `nfwarm/use-plugin`
  puts it in the machine and has the JVM load it, in 2 or 3 seconds. Without that the JVM
  would keep the plugin it has, while Nextflow's log said it had started the other.
- Every visitor's first run has the same name, as the random numbers are saved too.

**The files are on a disk, not in memory.** `root.erofs` has Java, Nextflow, Funnel and
the rest. The page reads the parts it needs with Range requests, and `site.mjs` puts
those that the examples read (`out/reads.json`, from `run.mjs --examples`) first — the
pieces the machine's start reads ahead of the rest, and how many those are. A first
visit asks for the start's pieces in one request, and leaves an example's until it is
run (`web/disk.js`).

**Java and Nextflow are cut down.** Java is a `jlink` runtime with only the modules
that Nextflow uses. Nextflow starts straight from its jar, without its launcher.
Both are stored uncompressed, since zstd then does better on the whole.

**Memory is given back before saving.** The JVM collects its garbage, and the kernel
lets go of what Funnel read as it started.

**The page keeps little in memory.** Browsers on iPhones reload a page at somewhere
around 1.5 GB. The saved machine goes into memory in 16 MiB pieces, each freed after it is
copied. `patchUnkernel` in `site.mjs` changes unkernel for this, so a new version of
unkernel may need a new patch: the build stops if it doesn't fit. On touch screens,
unkernel's JIT is off, which saves about 70 MB.

**There are few requests.** GitHub Pages limits how many a network may make. The page
is an `index.html` and one script, made by [esbuild](https://esbuild.github.io), and the
saved machine is in a few large files. The browser keeps all of it, so a second visit
downloads nothing again until the next build. If the server says it gets too many
requests, the page waits and tries again.

Measured in headless Chromium in December 2026, on a 4-core cloud machine:

| | |
| --- | --- |
| Saved machine, as downloaded | 55 MiB |
| Read from the disk on a first visit, with `hello.nf` | 44 MiB |
| Start, with the site served locally | about 5 s |
| `nextflow run hello.nf` | 5–6 s |
| The same with `NXF_WARM=false`, in Node | about 60 s the first time, then less |
| Memory of the page, at its peak | 0.6–0.7 GB |

The bug button at the bottom left of the terminal (on phones, at the right of
its buttons) shows a visit's own numbers. Older
measurements, and what each step saved, are in this file's git history.

## Browsers

- **Several CPUs need cross-origin isolation:** the headers
  `Cross-Origin-Opener-Policy: same-origin` and
  `Cross-Origin-Embedder-Policy: require-corp`. `serve.mjs` sends them, with
  `Cross-Origin-Resource-Policy: cross-origin` for pages that embed the demo, and `site.mjs`
  writes them to `_headers` for Netlify and Cloudflare Pages. On GitHub Pages, which
  can't, the service worker (`web/sw.js`) adds them, and the page reloads once.
- **Without a service worker,** as in some private windows and in the browser inside
  apps such as LinkedIn on iPhones, the page starts the machine with one CPU. `hello.nf`
  takes about 8 s there, and the page writes Funnel's dashboard into its frame itself
  (`web/dashboard.js`), without Back, or a tab of its own. If a new version of Funnel
  breaks that, the page's own list of tasks takes its place. `node serve.mjs --plain` serves the site without the headers, to try that.
- **Funnel's dashboard** is otherwise answered by the service worker, which asks Funnel in the
  machine. It leaves out the dashboard's links to Google Fonts, and makes it work under
  a path such as `/nf-ga4gh/`.
- **Phones** show one view at a time, with tabs along the bottom, and a row of keys such
  as Esc and Ctrl over the keyboard. If the browser runs out of memory while the machine
  starts, the page asks before it tries again.
- All browsers on iPhones use WebKit. The machine needs JSPI, which WebKitGTK lacks as of
  2.52, so test it on a real iPhone.

## Hosting the page

`out/site` is static, and works on any host, at the root of a domain or under a path.
The host needs to:

- answer Range requests, for the machine's disk (`root.*.erofs`, 153 MiB)
- serve the `.zst` files as they are, without a `Content-Encoding` header
- allow the traffic: 1,000 first visits are about 100 GB

### On GitHub Pages

`.github/workflows/demo.yml` builds the demo on each pull request that changes it, and
publishes it from `main`. To turn publishing on, set **Settings → Pages → Source** to
**GitHub Actions**. A new release of the plugin starts a build too (`release.yml`).

- The machine is kept in the repository's Actions cache until the plugin or something in
  the machine changes, and so is that the examples passed on it. So a change to the page is
  checked in about 5 minutes. One to the machine takes about 10: once it is built, the
  examples and the page are checked at the same time.
- A pull request's site is only for its own check: it is compressed less (`site.mjs --quick`),
  and its disk isn't laid out for the examples unless they have passed on the machine before.
- A merge uses the machine that its pull request built, if nothing else has changed since
  and it was built in the last 7 days (`reuse.sh`). Pull requests from forks don't hand theirs over.
- GitHub drops caches that go unused for 7 days. To force a new machine, delete the
  `demo-machine-…` caches under **Actions → Caches**. Delete the `demo-base-…` ones too
  for Alpine's newest packages, which are otherwise updated each month.
- GitHub Pages has a soft limit of 100 GB a month, about 1,000 first visits.

A saved machine starts only with the unkernel version, disk, CPU count and memory size it
was saved with. Rebuild it after changing any of them.
