// Builds the demo machine in unkernel and saves it as a snapshot.
//
//   node build.mjs [--assets DIR] [--out DIR] [--cpus N] [--memory MiB] [--ca FILE]
//   node build.mjs --fallback   # only the machine with one CPU, from root.erofs
//   node build.mjs --base-key   # prints what base.erofs is made of, as a hash
//
// The machine is Alpine Linux with a jlink'd Java runtime, Nextflow, the
// nf-ga4gh plugin and Funnel (a TES server) running, warmed up by running
// hello.nf and drs.nf. Run ./fetch-assets.sh first. --ca adds a certificate
// authority for package downloads behind a TLS-inspecting proxy.
//
// Two machines: the first installs everything and saves its files as a disk
// image; the second starts from that, so that the files aren't in its memory,
// and is the one that is warmed up and saved.
//
// Writes, in --out (default ./out):
//   base.erofs      a disk with only the packages, Java and Nextflow, for the next
//                   build, and base.key, which says what it is made of
//   root.erofs      the machine's disk, which the page reads as it needs it
//   demo.snap.zst   the saved machine, zstd-compressed (what a page would serve)
//   demo.json       how to restore it: cpus, memory, unkernel version, sizes;
//                   and what it runs, and the commit it was built from (versions.mjs)
//   demo-1cpu.*     the same two for a machine with one CPU on the same disk, for
//                   browsers that can't run several (see "Hosting the page" in the
//                   README). It is made at the same time, by a second build.mjs.
import { createKernel, fetchDistro, directBackend, nodeFs, encodeSnapshot } from "unkernel";
import { cp, mkdir, readFile, writeFile, stat, copyFile, mkdtemp } from "node:fs/promises";
import { existsSync } from "node:fs";
import { spawn } from "node:child_process";
import { zstdCompressSync, constants as zc } from "node:zlib";
import { createHash } from "node:crypto";
import { tmpdir, availableParallelism } from "node:os";
import { join, resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { versions } from "./versions.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const { values: args } = parseArgs({
  options: {
    assets: { type: "string", default: join(here, "assets") },
    out: { type: "string", default: join(here, "out") },
    cpus: { type: "string", default: "4" },
    memory: { type: "string", default: "1024" },
    ca: { type: "string" },
    "base-key": { type: "boolean", default: false },
    fallback: { type: "boolean", default: false },
  },
});
const { fallback } = args;
const cpus = fallback ? 1 : Number(args.cpus);
const saved = fallback ? "demo-1cpu" : "demo"; // the files' name
const memoryMiB = Number(args.memory);
const assets = resolve(args.assets);
const out = resolve(args.out);
const missing = ["nextflow.jar", "nf-ga4gh.zip", "nf-ga4gh.version", "funnel", "drs-lite", "sprocket", "compliance"].filter((f) => !existsSync(join(assets, f)));
if (missing.length) {
  console.error(`Missing from ${assets}: ${missing.join(", ")}. Run ./fetch-assets.sh first (and check that it finished).`);
  process.exit(1);
}
await mkdir(out, { recursive: true });
const installed = await versions(assets);
const pluginVersion = installed.nfGa4gh;

// The packages, the Java runtime and Nextflow take the longest to install, and
// seldom change. So a disk with only them is kept in --out, and used again while
// all that it is made of is the same. A new month makes a new one, for Alpine's updates.
const PACKAGES = `
[ -f /host/extra-ca.crt ] && cat /host/extra-ca.crt >> /etc/ssl/certs/ca-certificates.crt
sed -n 's#/main$#/community#p' /etc/apk/repositories >> /etc/apk/repositories
# bash runs Nextflow's task scripts; BusyBox has the rest, unshare and mount included.
# For visitors: curl and jq to try the TES API by hand, tmux to split the terminal,
# bat to colour what cat shows (prompt.sh), python3 for the compliance tests.
apk add --no-cache bash curl jq tmux bat python3 >/dev/null
# a Java runtime with only the modules Nextflow uses, and a CDS archive.
# Its classes, like Nextflow's, are stored uncompressed: the snapshot is
# compressed as a whole, and zstd does far better on class files than on
# what zip has already deflated (26 MiB of the page's download down to 13).
apk add --no-cache --virtual .build openjdk21-jdk openjdk21-jmods binutils erofs-utils >/dev/null
# what makes the disks, below, which takes it out of the last one
mkdir -p /opt/erofs && cp $(which mkfs.erofs) $(ldd $(which mkfs.erofs) | grep -o '/[^ ]*' | sort -u) /opt/erofs/
# Of java.desktop, Nextflow needs java.beans and little else. jlink wants a
# class in each package the module exports, so keep the first of each package
# of the GUI code (and SwingContainer, which java.beans looks for), and leave
# out the rest: 14 MiB of the guest's memory.
gui='(javax/(swing|print|imageio|sound)|com/sun/(imageio|media|java|swing)|sun/(swing|print|font|java2d|awt/X11|awt/image))/'
keep=$( (echo javax/swing/SwingContainer.class
  /usr/lib/jvm/java-21-openjdk/bin/jmod list /usr/lib/jvm/java-21-openjdk/jmods/java.desktop.jmod |
    sed -n 's#^classes/##p' | grep -E "^$gui" | grep '[.]class$' | grep -v '[$]') |
  awk '{ p = $0; sub("/[^/]*$", "", p) } !seen[p]++ { printf "%s%s", s, $0; s = "|" }' | sed 's/[.]/[.]/g')
/usr/lib/jvm/java-21-openjdk/bin/jlink \\
  --add-modules java.base,java.compiler,java.desktop,java.logging,java.management,java.naming,java.net.http,java.prefs,java.scripting,java.security.jgss,java.security.sasl,java.sql,java.xml,jdk.charsets,jdk.crypto.ec,jdk.management,jdk.unsupported,jdk.zipfs \\
  --strip-debug --no-man-pages --no-header-files --generate-cds-archive \\
  --exclude-resources "regex:/java.desktop/(?!($keep)\\$)$gui.*[.]class" \\
  --output /opt/jre >/dev/null
# only for heaps over 32 GB
rm /opt/jre/lib/server/classes_nocoops.jsa
# the GUI code's native libraries
(cd /opt/jre/lib && rm -f libfontmanager.so libawt_xawt.so libmlib_image.so libsplashscreen.so libjsound.so libjavajpeg.so liblcms.so libjawt.so)
# Nextflow's jar, stored (33 MiB of download down to 18), without what only
# its plugin downloader uses (the registry's client, on Micronaut, Reactor and
# Jackson), since the machine has no network, and without Woodstox, an XML
# parser that nothing uses: 20 MiB of the guest's memory.
mkdir -p /opt/nextflow /tmp/nfjar && cd /tmp/nfjar && /usr/lib/jvm/java-21-openjdk/bin/jar xf /host/nextflow.jar
for d in . META-INF/versions/*; do
  (cd $d && rm -rf io/seqera/npr io/micronaut reactor org/reactivestreams com/fasterxml/jackson com/ctc/wstx org/codehaus/stax2)
done
rm -rf META-INF/micronaut
(cd META-INF/services && rm -f io.micronaut.* reactor.* com.fasterxml.* com.ctc.* org.codehaus.stax2.* javax.xml.stream.*)
/usr/lib/jvm/java-21-openjdk/bin/jar --create --no-compress --no-manifest --file /opt/nextflow/nextflow.jar -C /tmp/nfjar .
cd / && rm -rf /tmp/nfjar
# the warm-JVM server, against the Nextflow jar it runs with
mkdir -p /tmp/nfwarm-src/nfwarm && cp /host/Server.java /tmp/nfwarm-src/nfwarm/
/usr/lib/jvm/java-21-openjdk/bin/javac --release 21 -proc:none -nowarn -cp /opt/nextflow/nextflow.jar -d /tmp/nfwarm-src/classes /tmp/nfwarm-src/nfwarm/Server.java
/usr/lib/jvm/java-21-openjdk/bin/jar cf /opt/nextflow/nfwarm.jar -C /tmp/nfwarm-src/classes .
rm -rf /tmp/nfwarm-src
apk del .build >/dev/null
rm -rf /var/cache/apk/* /usr/share/man /usr/share/doc
du -sh /opt/jre /opt/nextflow/nextflow.jar`;
const BASE = `
mkdir -p /tmp/root && mount --bind / /tmp/root
cd /opt/erofs && ./ld-musl-*.so.1 --library-path . ./mkfs.erofs --quiet -L kwroot -zlz4 -C65536 /host/base.erofs /tmp/root
umount /tmp/root`;
const unkernelVersion = JSON.parse(await readFile(join(here, "node_modules/unkernel/package.json"), "utf8")).version; // which has Alpine's
const baseParts = [PACKAGES, BASE, unkernelVersion, new Date().toISOString().slice(0, 7), await readFile(join(assets, "nextflow.jar")),
  await readFile(join(here, "nfwarm/nfwarm/Server.java")), args.ca ? await readFile(resolve(args.ca)) : ""];
const sha256 = (data) => createHash("sha256").update(data).digest("hex");
const baseKey = sha256(baseParts.map(sha256).join());
if (args["base-key"]) {
  console.log(baseKey);
  process.exit(0);
}
const base = join(out, "base.erofs"), baseKeyFile = join(out, "base.key");
const haveBase = existsSync(base) && existsSync(baseKeyFile) && (await readFile(baseKeyFile, "utf8")) === baseKey;

// Everything the guest needs, in one folder mounted at /host while building.
const stage = await mkdtemp(join(tmpdir(), "nf-ga4gh-demo-"));
for (const f of ["nextflow.jar", "nf-ga4gh.zip", "funnel", "drs-lite", "sprocket"]) await copyFile(join(assets, f), join(stage, f));
for (const f of ["nextflow-slim", "nextflow-java-args", "nocontainer", "prompt.sh", "hello.nf", "drs.nf", "drs/inputs/sequences.fa", "tes.config", "sprocket.toml", "funnel/funnel.yaml",
  "nfwarm/nfwarm/Server.java", "nfwarm/client.sh", "nfwarm/nfwarm-server"])
  await copyFile(join(here, f), join(stage, f.split("/").pop()));
await cp(join(here, "examples"), join(stage, "examples"), { recursive: true });
await cp(join(assets, "compliance"), join(stage, "compliance"), { recursive: true });
if (args.ca) await copyFile(resolve(args.ca), join(stage, "extra-ca.crt"));

const secs = (t) => ((Date.now() - t) / 1000).toFixed(1) + " s";
const t0 = Date.now();
let vm;
let host;
let distroSha256;
// The snapshot records the machine's disk by its SHA-256, so it restores from
// any copy of the image: a file here, a URL in the browser.
async function start(image, memory) {
  distroSha256 = sha256(await readFile(image));
  vm = await createKernel({
    distro: { kind: "file", path: image, readOnly: true, sha256: distroSha256 },
    net: directBackend(),
    memoryMiB: memory,
    cpus,
    log: () => {},
  });
  host = await vm.mount("/host", nodeFs(stage));
}
if (!fallback) await start(haveBase ? base : await fetchDistro("alpine"), 2048); // room for the packages and what they are made into

// Visitors get the guest's default account, `user`; the setup runs as root.
async function sh(name, script, user = "root") {
  const t = Date.now();
  const r = await vm.exec("sh", ["-ec", script], { user, timeout: 1_800_000 });
  // without Java's notes on its class archive, which would hide an error above them
  const lines = `${r.stdout ?? ""}${r.stderr ?? ""}`.trim().split("\n").filter((l) => !l.includes("[warning][cds]"))
    .slice(r.exitCode ? -60 : -12).join("\n    ");
  console.log(`[${name}] ${secs(t)}${lines ? "\n    " + lines : ""}`);
  if (r.exitCode !== 0) throw new Error(`${name} failed with exit code ${r.exitCode}`);
  return r;
}

if (fallback) console.log("[disk] the one in --out");
else if (haveBase) console.log("[packages] kept from an earlier build");
else {
  await sh("packages", PACKAGES);
  await sh("base", BASE);
  await writeFile(baseKeyFile, ""); // in case the copy is cut short
  await copyFile(join(stage, "base.erofs"), base);
  await writeFile(baseKeyFile, baseKey);
}

if (!fallback) await sh("install", `
mkdir -p /opt/nextflow/home/plugins/nf-ga4gh-${pluginVersion} /opt/demo
install -m 755 /host/nextflow-slim /usr/local/bin/nextflow
install -m 755 /host/funnel /host/drs-lite /host/sprocket /host/nocontainer /host/nfwarm-server /usr/local/bin/
cp /host/client.sh /opt/nextflow/nfwarm-client.sh
cp /host/nextflow-java-args /opt/nextflow/java-args
cp /host/funnel.yaml /opt/demo/
install -m 644 /host/prompt.sh /etc/profile.d/kw-prompt.sh
# bat has no language for Nextflow, whose own is made from Groovy's
mkdir -p /etc/bat && printf '%s\\n' '--map-syntax "*.nf:Groovy"' '--map-syntax "*.config:Groovy"' --theme=base16 --style=plain --paging=never > /etc/bat/config
cd /opt/nextflow/home/plugins/nf-ga4gh-${pluginVersion} && unzip -q /host/nf-ga4gh.zip
# the TES settings apply to every run, so \`nextflow run hello.nf\` is enough
sed "s/PLUGIN_VERSION/${pluginVersion}/" /host/tes.config > /opt/nextflow/home/config
# the visitor's account owns Nextflow's home and CDS archive, which runs update
chown -R user:user /opt/nextflow
install -o user -g user -m 644 /host/hello.nf /host/drs.nf /host/examples/* /home/user/
# drs-lite serves the files under ~/drs: an input to start with, and
# whatever drs.nf publishes to ~/drs/results
install -d -o user -g user /home/user/drs /home/user/drs/inputs /home/user/drs/results
install -d -o user -g user /home/user/.config /home/user/.config/sprocket /home/user/.cache /home/user/.cache/sprocket-tes
install -o user -g user -m 644 /host/sprocket.toml /home/user/.config/sprocket/
install -o user -g user -m 644 /host/sequences.fa /home/user/drs/inputs/
# The compliance tests (compliance.sh), with Python's compiled files made here,
# where the machine's own Python is. The runner writes a page of its report in web/.
cp -r /host/compliance /opt/compliance
# its packages, and py-tes among them, for any script (py-tes.py)
echo /opt/compliance/lib > "$(python3 -c 'import site; print(site.getsitepackages()[0])')/demo.pth"
python3 -m compileall -q --invalidation-mode unchecked-hash -j 0 /opt/compliance
chown -R user:user /opt/compliance/compliance_suite/web
du -sh /opt/compliance /usr/local/bin/funnel /usr/local/bin/drs-lite /opt/nextflow/home/plugins`);

// The disk: this machine's files, compressed, in the format of the Alpine
// image that it started from. Not what is mounted on them, such as /tmp.
if (!fallback) await sh("disk", `
mkdir -p /tmp/root && mv /opt/erofs /tmp/ && mount --bind / /tmp/root
cd /tmp/erofs && ./ld-musl-*.so.1 --library-path . ./mkfs.erofs --quiet -L kwroot -zlz4hc,level=9 -C65536 /host/root.erofs /tmp/root
ls -la /host/root.erofs`);
const image = join(out, "root.erofs");
let other; // the build of the machine with one CPU
if (!fallback) {
  await host.unmount();
  await vm.stop?.();
  await copyFile(join(stage, "root.erofs"), image);
  if (cpus > 1) {
    const child = spawn(process.execPath, [import.meta.filename, "--fallback", "--assets", assets, "--out", out, "--memory", args.memory], { stdio: ["ignore", "pipe", "inherit"] });
    let said = "";
    child.stdout.on("data", (data) => (said += data));
    other = new Promise((done) => child.on("close", (code) => done({ code, said })));
  }
}
await start(image, memoryMiB);

await sh("funnel", `
cd /opt/demo && (setsid funnel server run --config /opt/demo/funnel.yaml > /var/log/funnel.log 2>&1 &)
for i in $(seq 1 60); do wget -q -O /dev/null http://localhost:8000/service-info 2>/dev/null && echo "Funnel is up" && exit 0; sleep 1; done
tail /var/log/funnel.log; exit 1`);

// the DRS server, as the visitor's account: it only reads their files
await sh("drs", `
(setsid drs-lite -root /home/user/drs -addr localhost:5000 > /tmp/drs-lite.log 2>&1 &)
for i in $(seq 1 30); do wget -q -O - http://localhost:5000/ga4gh/drs/v1/service-info 2>/dev/null | grep -q '"drs"' && echo "drs-lite is up" && exit 0; sleep 1; done
cat /tmp/drs-lite.log; exit 1`, "user");

// One run without the warm JVM below, over both TES and DRS: run.mjs --examples
// checks the rest of the machine, but always with the warm JVM.
if (!fallback) await sh("cold run", `cd ~ && NXF_ANSI_LOG=false nextflow run drs.nf > /tmp/cold-run.log 2>&1 || { cat /tmp/cold-run.log; exit 1; }
grep -q "Initialized TES executor" /tmp/cold-run.log && grep -q "^gc_rich.*100.0%" drs/results/sequences.gc.tsv || { cat /tmp/cold-run.log drs/results/*; exit 1; }
grep -E "TES executor|published as" /tmp/cold-run.log`, "user");

// A Nextflow JVM, kept warm in the snapshot: it runs hello.nf and drs.nf four times in-process,
// then serves the visitor's `nextflow run` in their home (see nfwarm/).
await sh("warm JVM", `cd ~ && (setsid nfwarm-server run hello.nf --and run drs.nf > /tmp/nfwarm.log 2>&1 < /dev/null &)
for i in $(seq 1 600); do grep -q "^.nfwarm. ready" /tmp/nfwarm.log 2>/dev/null && break; sleep 1; done
cat /tmp/nfwarm.log | grep "^.nfwarm"; grep -q "^.nfwarm. ready" /tmp/nfwarm.log
grep -c "from a TES task" /tmp/nfwarm.log; grep -c "published as" /tmp/nfwarm.log`, "user");
await sh("tidy", `
cd /home/user && rm -rf work .nextflow.log* /tmp/cold-run.log /tmp/funnel-work-dir/* /tmp/nc.log drs/results/*
# Nextflow's history and cache, but not plr/: the warm JVM's plugin manager
# keeps using the folder it set up there
find .nextflow -mindepth 1 -maxdepth 1 ! -name plr -exec rm -rf {} +
# the cold run's CDS archive: 10 MiB of download for a run without the
# warm JVM, which rebuilds it on its first run
rm -f /opt/nextflow/nf.jsa
# start Funnel again on an empty database, so a visitor sees only their own tasks
pkill -x funnel; sleep 1
rm -f /opt/demo/funnel-work-dir/funnel.db
# in a cgroup, so that what it read of its program can be let go (below)
sync && echo 3 > /proc/sys/vm/drop_caches
echo +memory > /sys/fs/cgroup/cgroup.subtree_control && mkdir /sys/fs/cgroup/funnel
cd /opt/demo && (sh -c 'echo $$ > /sys/fs/cgroup/funnel/cgroup.procs; exec setsid funnel server run --config /opt/demo/funnel.yaml' > /var/log/funnel.log 2>&1 &)
for i in $(seq 1 60); do wget -q -O - http://localhost:8000/v1/tasks 2>/dev/null && break; sleep 1; done
# Funnel's start reads much of its 83 MB program, for its cloud backends, that
# the demo doesn't need again. What it does need is read from the disk. (It can't
# free as much as it is asked to, which is an error.)
echo 64M > /sys/fs/cgroup/funnel/memory.reclaim || true
wget -q -O /dev/null http://localhost:8000/v1/tasks
rm -f /tmp/nfwarm.log
sync && echo 3 > /proc/sys/vm/drop_caches
# The snapshot holds each 64 KiB block with a page in use, so gather the pages
# in use together: about 38 MiB less of it.
echo 1 > /proc/sys/vm/compact_memory
free -m | sed -n 2p`);

await host.unmount(); // the page has no host folder
let t = Date.now();
const snapshot = () => new Promise((ok, fail) =>
  vm.snapshot({ commit: (s) => ok(encodeSnapshot(s)) }).catch(fail));
// The last command's messages to and from the machine can still be on their way,
// which refuses a snapshot, and leaves the machine running: try again
let raw;
for (let tries = 1; !raw; tries++) {
  try {
    raw = await snapshot();
  } catch (err) {
    if (tries === 20 || !/ in flight$/.test(err.message)) throw err;
    console.log(`[snapshot] ${err.message}: trying again`);
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
}
const zst = zstdCompressSync(raw, { params: { [zc.ZSTD_c_compressionLevel]: 19, [zc.ZSTD_c_nbWorkers]: availableParallelism() } });
await writeFile(join(out, `${saved}.snap.zst`), zst);
const mib = (n) => +(n / 2 ** 20).toFixed(1);
const info = {
  distroSha256, cpus, memoryMiB, unkernel: unkernelVersion, ...installed,
  snapshotBytes: raw.length, snapshotMiB: mib(raw.length), zstdMiB: mib(zst.length),
  builtAt: new Date().toISOString(),
};
await writeFile(join(out, `${saved}.json`), JSON.stringify(info, null, 2) + "\n");
console.log(`[snapshot] ${secs(t)}: ${info.snapshotMiB} MiB, ${info.zstdMiB} MiB compressed`);
if (other) {
  const { code, said } = await other;
  console.log(`The machine with one CPU:\n${said.replace(/^/gm, "  ")}`);
  if (code !== 0) throw new Error("the machine with one CPU could not be built");
}
console.log(`[done] ${secs(t0)}, in ${out}`);
process.exit(0);
