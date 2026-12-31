// Files the visitor picks, as a read-only file system in the machine. (files.js is the
// site's own small text files; this one is theirs.) Every browser can
// hand a page files, which is what makes this the way in where folder.js is not: no
// browser on an iPhone or an iPad can hand over a folder, and nor can Firefox. Nothing
// is uploaded — the bytes go from the file to the machine in this tab, as with a folder.
//
// It is read-only: a workflow reads what was picked and writes its results in its own
// work directory, as it would for any input it does not own.
import { FsError } from "./unkernel/web.mjs";

const EMPTY = new Uint8Array(0);
const parts = (path) => path.split("/").filter((name) => name && name !== ".");
// A name the machine can hold: no separators, no control characters, never empty
const clean = (name) => name.replace(/[\u0000-\u001f\\/]+/g, "_").replace(/^\.+$/, "_").slice(0, 120) || "file";

export class FilesFs {
  constructor(files = []) {
    this.root = { dirs: new Map(), files: new Map() };
    this.count = 0;
    this.bytes = 0;
    this.at = Date.now();
    this.add(files);
  }
  // Add what was picked. A file picked twice replaces the one that was there, as a copy
  // over it would. A folder picked whole keeps its shape, where the browser gives it.
  add(files) {
    let added = 0;
    for (const file of files) {
      const names = parts(file.webkitRelativePath || file.name).map(clean);
      if (!names.length) continue;
      const name = names.pop();
      let at = this.root;
      for (const step of names) {
        if (at.files.has(step)) at.files.delete(step); // a name is one thing or the other
        if (!at.dirs.has(step)) at.dirs.set(step, { dirs: new Map(), files: new Map() });
        at = at.dirs.get(step);
      }
      if (at.dirs.has(name)) continue; // a directory of that name is already here
      const before = at.files.get(name);
      if (before) this.bytes -= before.size;
      else this.count++;
      at.files.set(name, file);
      this.bytes += file.size;
      added++;
    }
    if (added) this.at = Date.now();
    return added;
  }
  find(path) {
    let at = this.root;
    const names = parts(path);
    for (const [i, name] of names.entries()) {
      const last = i === names.length - 1;
      if (last && at.files.has(name)) return { file: at.files.get(name) };
      const next = at.dirs.get(name);
      if (!next) throw new FsError("ENOENT");
      at = next;
    }
    return { dir: at };
  }

  getattr(path) {
    const { file, dir } = this.find(path);
    if (dir) return { type: "dir", mode: 0o555, size: 4096, mtimeMs: this.at };
    return { type: "file", mode: 0o444, size: file.size, mtimeMs: file.lastModified, ctimeMs: file.lastModified };
  }
  readdir(path) {
    const { dir } = this.find(path);
    if (!dir) throw new FsError("ENOTDIR");
    return [
      ...[...dir.dirs.keys()].map((name) => ({ name, type: "dir" })),
      ...[...dir.files.keys()].map((name) => ({ name, type: "file" })),
    ];
  }
  open(path, flags) {
    const { file } = this.find(path);
    if (!file) throw new FsError("EISDIR");
    if (flags?.write || flags?.truncate || flags?.append) throw new FsError("EROFS");
    return {
      async read(offset, length) {
        if (offset >= file.size) return EMPTY;
        return new Uint8Array(await file.slice(offset, offset + length).arrayBuffer());
      },
      getattr: () => this.getattr(path),
    };
  }
  // Nothing here can be changed, and the guest is told so rather than left to guess
  create() { throw new FsError("EROFS"); }
  mkdir() { throw new FsError("EROFS"); }
  remove() { throw new FsError("EROFS"); }
  rename() { throw new FsError("EROFS"); }
  setattr() { throw new FsError("EROFS"); }
  statfs() {
    const blocks = Math.ceil(this.bytes / 4096) + 1;
    return { bsize: 4096, blocks, bfree: 0, files: this.count, ffree: 0 };
  }
}

// The Fs the mount gets: own methods, not a class's prototype (as folder.js does).
export function filesFs(fs) {
  const own = {};
  for (const name of ["getattr", "readdir", "open", "create", "mkdir", "remove", "rename", "setattr", "statfs"]) own[name] = (...args) => fs[name](...args);
  own.inner = fs;
  return own;
}

// Ask for files. Resolves to an empty list if they change their mind. `directory` asks
// for a whole folder's files, which only some browsers offer (webkitdirectory): it is
// a copy of what is in it, not the live folder of folder.js.
export function askForFiles({ directory = false } = {}) {
  return new Promise((resolve) => {
    const input = document.createElement("input");
    input.type = "file";
    input.multiple = true;
    if (directory) input.webkitdirectory = true;
    input.style.cssText = "position:fixed;left:-9999px;width:1px;height:1px;opacity:0";
    let done = false;
    const over = (files) => {
      if (done) return;
      done = true;
      input.remove();
      resolve([...files]);
    };
    input.addEventListener("change", () => over(input.files ?? []));
    input.addEventListener("cancel", () => over([])); // where the browser says so
    document.body.append(input);
    input.click();
  });
}

// Can a folder of files be picked in one go? Not on a phone, where only files can.
export const canPickFolderOfFiles = () => "webkitdirectory" in HTMLInputElement.prototype
  && !/iPad|iPhone|iPod|Android/.test(navigator.userAgent);

// The page's entry for it: one button that picks, and one that takes them out again.
// The panel and the Examples tab show the same thing, so it says the same in both.
export function filesEntry(picks, { mark }) {
  const box = document.createElement("div");
  box.className = "file-pick file-add";
  const pick = Object.assign(document.createElement("button"), { type: "button", className: "file-open" });
  const words = document.createElement("span"), title = document.createElement("b"), about = document.createElement("small");
  words.append(title, about);
  const drop = Object.assign(document.createElement("button"), { type: "button", className: "file-drop" });
  drop.title = drop.ariaLabel = "Take the files out of the machine";
  pick.onclick = () => picks.add().catch(console.error);
  drop.onclick = () => picks.close().catch(console.error);
  picks.watch(() => {
    pick.innerHTML = mark("file-plus");
    pick.append(words);
    drop.innerHTML = mark("x");
    title.textContent = picks.count ? "Add more files\u2026" : "Add files\u2026";
    about.textContent = picks.count
      ? `${picks.count} ${picks.count === 1 ? "file" : "files"}, ${saySize(picks.bytes)}, at ${picks.where}`
      : "Files from this device, for a workflow to read. They stay on it.";
    drop.hidden = !picks.count;
  });
  box.append(pick, drop);
  return box;
}

// How many, in words, for the page to show
export const saySize = (bytes) => {
  const units = [["GiB", 1 << 30], ["MiB", 1 << 20], ["KiB", 1024]];
  const [name, size] = units.find(([, size]) => bytes >= size) ?? ["bytes", 1];
  const much = bytes / size;
  return `${much < 10 && size > 1 ? much.toFixed(1) : Math.round(much)} ${name}`;
};
