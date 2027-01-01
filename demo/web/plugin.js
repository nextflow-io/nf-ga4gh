// The version of nf-ga4gh that Nextflow uses. The machine has one, and the page has a few
// other releases (../plugins.mjs), which it puts in the machine when one is picked. The
// menu is the browser's own, over the version in the line under the terminal, so that a
// phone shows it as it shows every menu.
const words = (version) => `nf-ga4gh ${version}`;
const strong = (version) => Object.assign(document.createElement("b"), { textContent: words(version) });

// `shown(version)` is called with the version in use, at first and after each change.
// Returns a function that takes the machine's `exec`, once it is up.
export function setUpPlugin(box, { plugins, installed, shown, say }) {
  const label = document.createElement("span"), menu = document.createElement("select");
  let inUse = installed, exec = null;
  menu.setAttribute("aria-label", "Version of nf-ga4gh");
  menu.title = "Use another version of nf-ga4gh";
  menu.disabled = true;
  menu.append(...plugins.map(({ version }, i) => new Option(`${words(version)}${i ? "" : " (latest)"}`, version)));
  box.append(label, menu);
  const show = (version) => {
    inUse = menu.value = version;
    label.textContent = words(version);
    shown(version);
  };
  show(installed);

  menu.onchange = async () => {
    const { version, file } = plugins.find((p) => p.version === menu.value);
    menu.disabled = true;
    label.textContent = `${words(version)}…`;
    say(["Changing to ", strong(version), "…"], 60, "going");
    try {
      let input = "";
      if (file) {
        const res = await fetch(file);
        if (!res.ok) throw new Error(`${file}: ${res.status} ${res.statusText}`);
        input = new Uint8Array(await res.arrayBuffer());
      }
      const { stdout, stderr, exitCode } = await exec("use-plugin", [version], { input, timeout: 600_000 }); // it waits for a run that is going
      const loaded = stdout.trim().split("\n").at(-1);
      if (exitCode || loaded !== version) throw new Error(`asked for ${words(version)}, got ${loaded || "nothing"}: ${stderr}`);
      show(version);
      say(["Changed to ", strong(version), "!"], 6, "done");
    } catch (err) {
      console.error(err);
      show(inUse);
      say(["Could not change to ", strong(version)], 6, "failed");
    }
    menu.disabled = false;
  };
  return (run) => {
    exec = run;
    menu.disabled = false;
  };
}
