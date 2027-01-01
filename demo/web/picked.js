// Files the visitor picked, in the machine: what there is where the browser cannot open
// a folder (folder.js), which is every one on an iPhone. A plain file input works
// everywhere, and gives the page `File`s: a view of the files as they were when they were
// picked, which cannot be written to. So this is a read-only `Fs`, at ~/files. Nothing is
// uploaded: the bytes go from the file to the machine in this tab.
import { FsError } from "./unkernel/web.mjs";

export const PLACE = "files"; // in the home folder

const EMPTY = new Uint8Array(0);
const isDir = (node) => node instanceof Map;
// The names in a path the browser gives, as the machine can hold them: no control characters
const parts = (path) => path.split("/").filter((name) => name && name !== "." && name !== "..").map((name) => name.replace(/[\x00-\x1f\x7f]+/g, "_"));
// The same file, picked again
const same = (a, b) => a instanceof File && b instanceof File && a.size === b.size && a.lastModified === b.lastModified;

export class FilesFs {
  constructor() {
    this.clear();
  }
  // What the guest has open stays open: it has the File
  clear() {
    this.root = new Map(); // name -> a File, or a Map of the same for a folder
    this.count = 0;
    this.changed = Date.now();
  }
  // Every photo an iPhone hands over may be called image.jpg, so a name that is taken gets
  // a number, and nothing is replaced. A folder's files stay together, under one name.
  add(files) {
    const names = new Map(); // the top name it came with -> the one it has here
    for (const file of files) {
      const [first, ...rest] = parts(file.webkitRelativePath || file.name);
      if (!first) continue;
      if (!rest.length) {
        const name = this.free(first, file);
        if (!this.root.has(name)) this.count++;
        this.root.set(name, file);
        continue;
      }
      if (!names.has(first)) {
        names.set(first, this.free(first));
        this.root.set(names.get(first), new Map());
      }
      let at = this.root.get(names.get(first));
      const last = rest.pop();
      for (const name of rest) {
        if (!at.has(name)) at.set(name, new Map());
        at = at.get(name);
      }
      at.set(last, file);
      this.count++;
    }
    this.changed = Date.now();
  }
  free(name, file) {
    const dot = name.indexOf(".", 1), end = dot < 0 || !file ? name.length : dot; // reads.fq.gz -> reads-2.fq.gz
    let to = name;
    for (let n = 2; this.root.has(to) && !same(this.root.get(to), file); n++) to = `${name.slice(0, end)}-${n}${name.slice(end)}`;
    return to;
  }
  // How much of it there is
  size(at = this.root) {
    let bytes = 0;
    for (const node of at.values()) bytes += isDir(node) ? this.size(node) : node.size;
    return bytes;
  }
  find(path) {
    let at = this.root;
    for (const name of path.split("/").filter(Boolean)) {
      if (!isDir(at)) throw new FsError("ENOTDIR");
      at = at.get(name);
      if (!at) throw new FsError("ENOENT");
    }
    return at;
  }
  attr(node) {
    return isDir(node)
      ? { type: "dir", mode: 0o555, size: 4096, mtimeMs: this.changed }
      : { type: "file", mode: 0o444, size: node.size, mtimeMs: node.lastModified, ctimeMs: node.lastModified };
  }

  getattr(path) {
    return this.attr(this.find(path));
  }
  readdir(path) {
    const dir = this.find(path);
    if (!isDir(dir)) throw new FsError("ENOTDIR");
    return [...dir].map(([name, node]) => ({ name, type: isDir(node) ? "dir" : "file" }));
  }
  open(path, flags) {
    const file = this.find(path);
    if (isDir(file)) throw new FsError("EISDIR");
    if (flags.write || flags.truncate) throw new FsError("EROFS");
    return {
      async read(offset, length) {
        if (offset >= file.size) return EMPTY;
        try {
          return new Uint8Array(await file.slice(offset, offset + length).arrayBuffer());
        } catch (err) { // it has changed or gone since it was picked, and browsers then refuse it
          throw new FsError("EIO", `${path}: ${err?.message}`);
        }
      },
      getattr: () => this.attr(file),
    };
  }
  statfs() {
    return { bsize: 4096, blocks: Math.ceil(this.size() / 4096) + 1, bfree: 0, files: this.count, ffree: 0 };
  }
}

// The Fs the mount gets: own methods, not a class's prototype. The ones that change
// something are missing, which unkernel answers with EROFS.
export function filesFs(fs) {
  const own = {};
  for (const name of ["getattr", "readdir", "open", "statfs"]) own[name] = (...args) => fs[name](...args);
  return own;
}

// A folder's files can come in this way too, on a computer. Phones have the attribute
// in some versions, and not always a picker behind it.
const HANDHELD = () => /iPad|iPhone|iPod|Android/.test(navigator.userAgent)
  || (navigator.platform === "MacIntel" && navigator.maxTouchPoints > 1); // an iPad says it is a Mac
export const canPickFolder = () => "webkitdirectory" in HTMLInputElement.prototype && !HANDHELD();

// Ask for files, or for all of a folder's. Resolves to none if the visitor changes their
// mind. Call it straight from a click, which is when a browser allows it.
export function askForFiles(folder = false) {
  return new Promise((resolve) => {
    const input = Object.assign(document.createElement("input"), { type: "file", multiple: true, hidden: true });
    if (folder) input.webkitdirectory = true;
    const done = () => {
      resolve([...input.files]);
      input.remove();
    };
    input.addEventListener("change", done);
    input.addEventListener("cancel", done);
    document.body.append(input); // Safari may forget one that is not in the page
    input.click();
  });
}

// A size, in words
export function saySize(bytes) {
  const [name, unit] = [["GiB", 2 ** 30], ["MiB", 2 ** 20], ["KiB", 1024]].find(([, unit]) => bytes >= unit) ?? [bytes === 1 ? "byte" : "bytes", 1];
  const much = bytes / unit;
  return `${much < 10 && unit > 1 ? much.toFixed(1) : Math.round(much)} ${name}`;
}

// The entry's words and buttons, for the panel (menu.js) and the Examples tab (main.js),
// which each have their own elements: `pick` adds files, `folder` a folder's, and
// `clear` takes them all out. `before` is called as one is pressed.
export function offerFiles(picked, { pick, title, about, folder, clear }, before = () => {}) {
  pick.title = "Pick files for the machine to read";
  folder.textContent = "Copy a folder\u2026";
  folder.title = "Pick a folder, and add a read-only copy of every file in it";
  folder.hidden = !canPickFolder();
  clear.textContent = "Remove";
  clear.title = "Take the files out of the machine. Yours stay as they are";
  for (const [button, act] of [[pick, () => picked.add()], [folder, () => picked.add(true)], [clear, () => picked.clear()]]) {
    button.type = "button";
    button.onclick = () => {
      before();
      act();
    };
  }
  picked.watch(() => {
    const { count } = picked.fs;
    title.textContent = count ? "Add more files\u2026" : "Add files\u2026";
    about.textContent = count
      ? `${count} ${count === 1 ? "file" : "files"} (${saySize(picked.fs.size())}) in ~/${picked.name}, as a read-only copy.`
      : "Everything stays in your browser. The demo reads a copy of your files and can\u2019t change the originals.";
    clear.hidden = !count;
  });
}
